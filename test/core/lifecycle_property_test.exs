defmodule AshBulkDurable.Core.LifecyclePropertyTest do
  @moduledoc """
  Bulk actions put through random sequences of runs, crashes, shutdowns,
  overlapping runs, retries and an abandon, checked after every
  transaction against what the engine promises (the model below).

  Nothing here is left to timing. Each run is a process of its own that
  stops at its safepoints: once it has taken the bulk action's lock, and
  after each commit. The test moves one run at a time from one safepoint to
  the next, so a sequence always replays the same way, and a failure
  shrinks to the shortest one that shows it. What truly concurrent runs do
  is the overlap stress test's to find
  (`test/stress/overlap_stress_test.exs`).

  A killed run's transaction rolls back on its own connection, so this runs
  outside the sandbox and deletes what it wrote.

  `PROPERTY_RUNS` sets how many cases it runs, for a longer look.
  """
  use ExUnit.Case, async: false
  use ExUnitProperties

  alias AshBulkDurable.{Core, EchoResolver}
  alias AshBulkDurable.Core.{BulkActionLock, CrashedRowError, Retry, Worker}
  alias AshBulkDurable.Stress.Applied
  alias AshBulkDurable.Test.{BulkAction, Repo, Row, Scope, User}
  alias Ecto.Adapters.SQL.Sandbox

  require Ash.Query

  defmodule RefusingResolver do
    @moduledoc "Refuses every value, which fails its row in phase 1."
    @behaviour AshBulkDurable.Core.Resolver

    @impl true
    def prepare(_args, _context), do: {:ok, nil}

    @impl true
    def resolve(value, nil, _context), do: {:error, "refused #{value}"}

    @impl true
    def finish(nil), do: :ok
  end

  defmodule KillingResolver do
    @moduledoc "Kills the run resolving a value of its, in phase 1."
    @behaviour AshBulkDurable.Core.Resolver

    @impl true
    def prepare(_args, _context), do: {:ok, nil}

    @impl true
    def resolve(_value, nil, _context) do
      [run | _] = Process.get(:"$callers")
      Process.exit(run, :kill)
      Process.sleep(:infinity)
    end

    @impl true
    def finish(nil), do: :ok
  end

  @moduletag :capture_log
  @max_runs "PROPERTY_RUNS" |> System.get_env("40") |> String.to_integer()

  @runnable [:queued, :running]
  @retryable [:completed_with_errors, :failed]
  @open [:pending, :resolved]

  # The engine's default limits on crashes. A start that finds no progress
  # since the last one has stalled. The third in a row runs each row alone,
  # or fails an all-or-nothing bulk action; one past the eighth fails a
  # per-row one. A row that stopped two runs while it ran alone fails.
  @max_stalled 3
  @max_attempts 2
  @gives_up_after 8

  @max_live 3

  setup_all do
    :ok = Sandbox.checkout(Repo, sandbox: false)

    Repo.query!("""
    CREATE TABLE IF NOT EXISTS stress_applied (
      id uuid PRIMARY KEY, owner_id uuid NOT NULL, row_index integer NOT NULL,
      value text NOT NULL, pass integer
    )
    """)

    Sandbox.checkin(Repo)

    on_exit(fn ->
      :ok = Sandbox.checkout(Repo, sandbox: false)
      Repo.query!("DROP TABLE IF EXISTS stress_applied")
    end)
  end

  # One reference at a time, so a run is always in one place, and no
  # liveness stamp from a ticker in between.
  setup do
    config = [phase1_concurrency: 1, alive_interval: :timer.hours(1), halving_min_rows: 2]

    previous =
      Map.new(config, fn {key, _} -> {key, Application.fetch_env(:ash_bulk_durable, key)} end)

    Application.put_all_env(ash_bulk_durable: config)

    on_exit(fn ->
      Enum.each(previous, fn
        {key, {:ok, value}} -> Application.put_env(:ash_bulk_durable, key, value)
        {key, :error} -> Application.delete_env(:ash_bulk_durable, key)
      end)
    end)
  end

  @tag timeout: @max_runs * 20_000
  property "a bulk action keeps its promises whatever happens to its runs" do
    check all bulk_action <- bulk_action(),
              commands <- list_of(command(), max_length: 40),
              max_runs: @max_runs,
              initial_size: 40 do
      replay(bulk_action, commands)
    end
  end

  # Sequences the property needs luck to reach, always run.
  for {name, rows, commands} <- [
        {"a run left over from before a retry doesn't write the row's new input", [:shared],
         [{:overtake, 1}, {:retry_shared, :good}, {:finish, 0}]},
        {"nor resolves its new reference", [{:bad, :reference}],
         [{:overtake, 1}, {:retry, [{0, {:good, :reference}}]}, {:finish, 0}]},
        {"a shutdown gives back the try of the row running alone", [{:good, :plain}],
         [{:crash, :kill, 1, 4}, {:crash, :shut_down, 2, 1}, :run]},
        {"but not once that row has failed", [{:bad, :resolver}, {:good, :plain}],
         [{:crash, :kill, 1, 4}, {:crash, :shut_down, 3, 1}, :run]},
        # The exception the worker's docs accept: the fifth run died on the
        # row, yet the row ends with no try counted.
        {"a shutdown gives a try back twice after a resolve under another run's lock",
         [{:good, :reference}],
         [
           {:crash, :kill, 1, 4},
           {:crash, :kill, 2, 1},
           {:start, 1},
           {:start, 1},
           {:step, 0, 1},
           {:step, 1, 0},
           {:step, 0, 0},
           {:step, 1, 1},
           {:shut_down, 0},
           :run
         ]}
      ] do
    test name do
      replay(
        %{mode: :per_row, chunk_size: 1, shared: :bad, rows: unquote(Macro.escape(rows))},
        unquote(Macro.escape(commands))
      )
    end
  end

  defp replay(bulk_action, commands) do
    in_a_bulk_action(bulk_action, fn state ->
      commands
      |> Enum.reduce(state, &command/2)
      |> settle()
      |> complete_with_corrections()
    end)
  end

  # ── What is generated ───────────────────────────────────────────────────

  defp bulk_action do
    fixed_map(%{
      mode: frequency([{3, constant(:per_row)}, {1, constant(:all_or_nothing)}]),
      chunk_size: integer(1..4),
      shared: class(),
      rows: list_of(row(), min_length: 1, max_length: 6)
    })
  end

  # A row that runs with the bulk action's shared input, or has its own:
  # what running it does, and where that is decided. `:reference` is
  # resolved in phase 1, to a value phase 2 runs; `:resolver` ends in phase 1.
  defp row, do: frequency([{1, constant(:shared)}, {4, own_row()}])

  defp own_row do
    one_of([
      tuple({class(), member_of([:plain, :reference])}),
      tuple({member_of([:bad, :killer]), constant(:resolver)})
    ])
  end

  defp class,
    do: frequency([{3, constant(:good)}, {2, constant(:bad)}, {1, constant(:killer)}])

  # Which run or row a command means is taken modulo those there are, so one
  # still means something once an earlier command is shrunk away. A command
  # that applies to nothing does nothing. A run started or moved goes on for
  # some commits, or for none, which may leave it holding the lock.
  defp command do
    which = integer(0..5)

    frequency([
      {4, tuple({constant(:start), integer(0..3)})},
      {8, tuple({constant(:step), which, integer(0..3)})},
      {3, constant(:run)},
      {2, tuple({constant(:finish), which})},
      {2, tuple({constant(:kill), which})},
      {2, tuple({constant(:shut_down), which})},
      {5,
       tuple({constant(:crash), member_of([:kill, :shut_down]), integer(1..3), integer(1..4)})},
      {6, tuple({constant(:overtake), integer(1..4)})},
      {8, tuple({constant(:retry), list_of(tuple({which, own_row()}), max_length: 2)})},
      {3, tuple({constant(:retry_shared), class()})},
      {3, tuple({constant(:retry_row), which, one_of([constant(nil), own_row()])})},
      {1, constant(:abandon)}
    ])
  end

  # ── The commands ────────────────────────────────────────────────────────

  # A start while another run is live is what follows one that went stale.
  defp command({:start, _commits}, %{live: live} = state) when length(live) >= @max_live,
    do: state

  defp command({:start, commits}, state) do
    {state, id} = start(state)
    step(state, id, commits)
  end

  defp command(:run, state) do
    case start(state) do
      {state, nil} -> state
      {state, id} -> finish(state, id)
    end
  end

  # Runs that start one after another, each stopped after some commits.
  defp command({:crash, how, commits, times}, state) do
    Enum.reduce(1..times, state, fn _time, state ->
      {state, id} = start(state)
      state = step(state, id, commits)
      if how == :kill, do: kill(state, id), else: shut_down(state, id)
    end)
  end

  # A run that goes stale after some commits, and one started in its place
  # that finishes.
  defp command({:overtake, commits}, state),
    do: command(:run, command({:start, commits}, state))

  defp command({:step, which, 0}, state), do: with_live(state, which, &step(state, &1))

  defp command({:step, which, commits}, state),
    do: with_live(state, which, &step(state, &1, commits))

  defp command({:finish, which}, state), do: with_live(state, which, &finish(state, &1))
  defp command({:kill, which}, state), do: with_live(state, which, &kill(state, &1))
  defp command({:shut_down, which}, state), do: with_live(state, which, &shut_down(state, &1))

  defp command({:retry, corrections}, state) do
    open = for row <- state.now.rows, row.status != :succeeded, do: row.index

    corrected =
      for {which, row} <- corrections, open != [], into: %{} do
        {Enum.at(open, rem(which, length(open))), input(state, row)}
      end

    retry(state, corrected, state.shared)
  end

  defp command({:retry_shared, class}, state),
    do: retry(state, %{}, input(state, {class, :plain}))

  defp command({:retry_row, which, correction}, state),
    do: retry_row(state, rem(which, length(state.now.rows)), correction)

  defp command(:abandon, state) do
    abandoned = Core.abandon(state.bulk_action, scope: state.scope)

    if reopenable?(state) do
      assert {:ok, _cancelled} = abandoned
      observe(state, %{state.now | status: :cancelled, result: nil})
    else
      assert {:error, _refused} = abandoned
      observe(state, state.now)
    end
  end

  defp with_live(%{live: []} = state, _which, _fun), do: state
  defp with_live(%{live: live}, which, fun), do: fun.(Enum.at(live, rem(which, length(live))))

  # ── Retries ─────────────────────────────────────────────────────────────

  # Neither a retry nor an abandon touches a bulk action a run holds.
  defp reopenable?(state), do: state.now.status in @retryable and not locked?(state)

  defp locked?(state), do: Enum.any?(state.live, &(state.runs[&1].at == :locked))

  defp retry(state, corrected, shared) do
    rows =
      Map.new(corrected, fn {i, input} ->
        {row_id(state, i), %{input: engine_input(state, input)}}
      end)

    opts = [scope: state.scope, rows: rows]

    opts =
      if shared == state.shared,
        do: opts,
        else: Keyword.put(opts, :input, engine_input(state, shared))

    result = Retry.retry(state.bulk_action, opts)
    open = for row <- state.now.rows, row.status != :succeeded, do: row.index

    if reopenable?(state) do
      assert {:ok, _retried} = result
      reopen(state, open, corrected, shared)
    else
      assert {:error, _refused} = result
      observe(state, state.now)
    end
  end

  defp retry_row(%{spec: %{mode: :all_or_nothing}} = state, _index, _correction), do: state

  defp retry_row(state, index, correction) do
    corrected = if correction, do: %{index => input(state, correction)}, else: %{}
    row = Ash.get!(Row, row_id(state, index), authorize?: false)

    opts =
      for {_index, input} <- corrected, do: {:input, engine_input(state, input)}

    result = Retry.retry_row(row, [scope: state.scope] ++ opts)
    unprocessed? = state.now.status == :failed and Enum.any?(state.now.rows, &open?/1)

    if reopenable?(state) and not unprocessed? and row.status == :failed do
      assert {:ok, _retried} = result
      reopen(state, [index], corrected, state.shared)
    else
      assert {:error, _refused} = result
      observe(state, state.now)
    end
  end

  # The bulk action is queued again in its next pass, with nothing counted
  # against it or the rows reopened. Rows that succeeded keep what they ran
  # with, also when that was a shared input now replaced.
  defp reopen(state, indexes, corrected, shared) do
    inputs =
      Map.new(state.now.rows, fn
        %{index: i, status: :succeeded} -> {i, current(state, i)}
        %{index: i} -> {i, Map.get(corrected, i, state.inputs[i])}
      end)

    state = %{
      state
      | inputs: inputs,
        shared: shared,
        bumps: Map.drop(state.bumps, indexes),
        isolating: nil,
        given_back?: false,
        progressed?: false,
        started?: false,
        shut_down?: false
    }

    rows =
      for row <- state.now.rows do
        if row.index in indexes,
          do: %{row | status: reopened(current(state, row.index)), attempts: 0, errors: []},
          else: row
      end

    observe(state, %{
      state.now
      | status: :queued,
        pass: state.now.pass + 1,
        stalled_starts: 0,
        isolating: nil,
        shutdown_stopped: false,
        result: nil,
        rows: rows
    })
  end

  defp reopened(%{place: :plain}), do: :resolved
  defp reopened(_reference), do: :pending

  # ── Runs ────────────────────────────────────────────────────────────────

  # Starts a run and takes it to its first safepoint: it holds the lock, or
  # had nothing to do. Gives its id, nil when it has ended.
  defp start(state) do
    id = map_size(state.runs) + 1
    bulk_action_id = state.bulk_action.id
    test = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        # So that `safepoint/4` tells this run, and its tasks, from any other
        # process.
        Process.put(:"$callers", [test])
        :ok = checkout()
        exit({:ran, Worker.run_now(bulk_action_id)})
      end)

    run = %{
      pid: pid,
      monitor: monitor,
      paused: nil,
      at: nil,
      pass: nil,
      overlapped?: state.live != [],
      ended: nil
    }

    runs =
      Map.new(state.runs, fn {i, r} ->
        {i, if(i in state.live, do: %{r | overlapped?: true}, else: r)}
      end)

    case next_safepoint(run) do
      # It found the lock held, and committed nothing.
      {:paused, %{at: :committed} = run} ->
        assert locked?(state)
        send(run.paused, {:go, pid})
        assert {:ended, {:ran, :busy}} = next_safepoint(run)
        {observe(state, state.now), nil}

      {:paused, run} ->
        assert state.now.status in @runnable and not locked?(state)
        state = %{state | runs: Map.put(runs, id, run), live: state.live ++ [id]}
        {observe(state, state.now), id}

      {:ended, reason} ->
        assert reason == {:ran, :ok} and state.now.status not in @runnable
        {observe(state, state.now), nil}
    end
  end

  defp finish(state, id) do
    if id in state.live, do: state |> step(id) |> finish(id), else: state
  end

  defp step(state, id, commits),
    do:
      Enum.reduce(1..commits//1, state, fn _commit, state -> state |> step(id) |> let_go(id) end)

  defp let_go(state, id) do
    if id in state.live and state.runs[id].at == :locked,
      do: state |> step(id) |> let_go(id),
      else: state
  end

  # Takes a run to its next safepoint, or its end, and checks what that
  # wrote: one transaction at most.
  defp step(state, id) do
    if id in state.live, do: step_live(state, id, state.runs[id]), else: state
  end

  defp step_live(state, id, run) do
    send(run.paused, {:go, run.pid})

    case next_safepoint(run) do
      {:paused, %{pass: nil} = run} ->
        started(put_run(state, id, %{run | pass: state.now.pass}), id)

      {:paused, run} ->
        state |> put_run(id, run) |> wrote(id)

      # Only the start of a bulk action given up on ends at its commit, which
      # `started/2` has seen; any other run ends having written nothing since
      # its last safepoint.
      {:ended, reason} ->
        ended(state, id, reason)
    end
  end

  # Kills a run where it stands: nothing it had not committed stays.
  defp kill(state, id) do
    if id in state.live do
      Process.exit(state.runs[id].pid, :kill)
      {:ended, :killed} = next_safepoint(state.runs[id])
      dead(state, id, :killed)
    else
      state
    end
  end

  # What the poller does with a run still going when its node stops: it kills
  # it, then marks the bulk action, unless another run holds it, so that its
  # next start counts neither a stall nor the row it was running alone.
  defp shut_down(state, id) do
    live? = id in state.live
    state = kill(state, id)

    if live? and state.now.status in @runnable and not locked?(state) do
      mark_shut_down!(state)
      state = put_in(state.runs[id].ended, :shut_down)
      observe(%{state | shut_down?: true}, %{state.now | shutdown_stopped: true})
    else
      state
    end
  end

  defp mark_shut_down!(state) do
    {:ok, _marked} =
      Ash.transaction([BulkAction], fn ->
        {:ok, locked} = BulkActionLock.lock(state.bulk_action.id, @runnable)

        locked
        |> Ash.Changeset.for_update(:count_crashes, %{shutdown_stopped: true}, authorize?: false)
        |> Ash.Changeset.force_change_attribute(:alive_at, nil)
        |> Ash.update!()
      end)
  end

  defp ended(state, id, :killed) do
    run = state.runs[id]

    # Another run, or a retry, may have dealt with the row while this one was
    # about to resolve it, which phase 1 does without the lock.
    assert run.overlapped? or run.pass < state.now.pass or
             Enum.any?(state.now.rows, &(open?(&1) and current(state, &1.index).class == :killer)),
           "run #{id} died with no row left to kill it"

    if isolating?(state, id) do
      assert id in Map.get(state.bumps, state.isolating, []),
             "run #{id} died on a row it did not count itself against"
    end

    dead(state, id, :killed)
  end

  defp ended(state, id, {:ran, result}) do
    run = state.runs[id]
    state = state |> put_in([:runs, id, :ended], :returned) |> leave(id)
    state = observe(state, state.now)

    # Alone, a run goes all the way to a verdict (a retry may have followed).
    # Only one that shared the bulk action with another may leave it to that
    # one.
    unless run.overlapped? do
      assert result == :ok

      assert state.now.pass > run.pass or state.now.status not in @runnable,
             "a run on its own ended without a verdict"
    end

    assert result in [:ok, {:stopped, :row_moved_on}]
    state
  end

  defp ended(_state, id, reason), do: flunk("run #{id} raised: #{inspect(reason)}")

  defp dead(state, id, how) do
    if state.runs[id].at == :locked, do: await_unlocked(state.bulk_action.id)
    state = state |> put_in([:runs, id, :ended], how) |> leave(id)
    observe(state, state.now)
  end

  defp leave(state, id), do: %{state | live: List.delete(state.live, id)}
  defp put_run(state, id, run), do: put_in(state.runs[id], run)

  # The lock goes with the killed run's connection, which Postgres may take
  # a moment to notice.
  defp await_unlocked(id, tries \\ 500) do
    {:ok, unlocked?} =
      Repo.transaction(fn ->
        Repo.query!("SELECT 1 FROM bulk_actions WHERE id = $1 FOR NO KEY UPDATE SKIP LOCKED", [
          Ecto.UUID.dump!(id)
        ]).num_rows == 1
      end)

    unless unlocked? do
      assert tries > 0, "a killed run kept its lock"
      Process.sleep(10)
      await_unlocked(id, tries - 1)
    end
  end

  # ── Safepoints ──────────────────────────────────────────────────────────

  # Called in the process whose query it was: the run's, or a phase-1 task's.
  @doc false
  def safepoint(_event, _measurements, metadata, test) do
    with [^test, run | _] <- Enum.reverse([self() | Process.get(:"$callers", [])]),
         at when not is_nil(at) <- safepoint(metadata) do
      send(test, {:paused, run, self(), at})

      receive do
        {:go, ^run} -> :ok
      end
    end
  end

  defp safepoint(%{query: "commit"}), do: :committed

  defp safepoint(%{source: "bulk_actions", query: query, result: {:ok, %{num_rows: 1}}}),
    do: if(query =~ "FOR NO KEY UPDATE", do: :locked)

  defp safepoint(_query), do: nil

  defp next_safepoint(%{pid: pid, monitor: monitor} = run) do
    receive do
      {:paused, ^pid, paused, at} -> {:paused, %{run | paused: paused, at: at}}
      {:DOWN, ^monitor, :process, ^pid, reason} -> {:ended, reason}
    after
      10_000 -> flunk("a run neither reached its next safepoint nor ended")
    end
  end

  # ── The model ───────────────────────────────────────────────────────────
  #
  # `state.now` is the bulk action as last read. A command whose outcome is
  # known in full (a start, a retry, an abandon, anything refused) is checked
  # against it whole, by `observe/2`; a run's own transaction may do one of a
  # few things, each checked by `wrote/2`. What must hold at any time is in
  # `holds!/1`. Beside it the model keeps what the engine must have counted:
  # `bumps`, the runs whose try at a row alone still counts against it, the
  # row being `isolating`, and what happened since the last start
  # (`progressed?`, `shut_down?`). `given_back?` is for an exception the
  # engine accepts: see `given_back/1`.

  defp observe(state, expected) do
    now = read(state)
    assert now == expected
    holds!(%{state | now: now})
  end

  # A start's own transaction. It counts as stalled when nothing moved since
  # the last one, unless a shutdown stopped that; a shutdown also takes back
  # the try of the row that was running alone.
  defp started(state, id) do
    assert state.runs[id].at == :committed
    stalled = stalled(state)
    gives_up? = gives_up?(state.spec.mode, stalled)
    given_back = given_back(state)

    rows =
      for row <- state.now.rows,
          do: if(row.index == given_back, do: %{row | attempts: row.attempts - 1}, else: row)

    state = if given_back, do: update_in(state.bumps[given_back], &tl/1), else: state

    state = %{
      state
      | started?: true,
        progressed?: false,
        shut_down?: false,
        isolating: nil,
        given_back?: false
    }

    observe(state, %{
      state.now
      | status: if(gives_up?, do: :failed, else: :running),
        result: if(gives_up?, do: "crashed"),
        stalled_starts: stalled,
        isolating: nil,
        shutdown_stopped: false,
        rows: rows
    })
  end

  defp stalled(state) do
    cond do
      not state.started? or state.progressed? -> 0
      state.shut_down? -> state.now.stalled_starts
      true -> state.now.stalled_starts + 1
    end
  end

  defp gives_up?(:all_or_nothing, stalled), do: stalled >= @max_stalled
  defp gives_up?(:per_row, stalled), do: stalled > @gives_up_after

  # The row a shutdown's next start gives a try back to, if any.
  #
  # That may be a row whose try is back already (`given_back?`), after a
  # resolve that found another run holding the lock. What it gets back then
  # is the try of a run that did die on it, which the worker's docs accept
  # (see "A shutdown is not a crash" there).
  defp given_back(%{shut_down?: true, given_back?: true, isolating: index} = state)
       when index != nil do
    if open?(row(state.now, index)) and state.bumps[index] != [], do: index
  end

  defp given_back(%{shut_down?: true, isolating: index} = state) when index != nil,
    do: if(open?(row(state.now, index)), do: index)

  defp given_back(_state), do: nil

  # A run's step after its start.
  defp wrote(state, id) do
    was = state.now
    now = read(state)
    run = state.runs[id]

    if now == was do
      state
    else
      assert run.at == :committed, "run #{id} wrote without committing"
      assert was.pass == run.pass, "a run of pass #{run.pass} wrote in pass #{was.pass}"
      assert now.pass == was.pass

      # Counted by starts and shutdowns alone.
      assert now.stalled_starts == was.stalled_starts
      assert now.shutdown_stopped == was.shutdown_stopped

      moved = for {old, new} <- Enum.zip(was.rows, now.rows), old != new, do: {old, new}
      state = Enum.reduce(moved, state, &moved(&2, id, &1))

      check_together(state, id, moved)

      # Phase 1 writes a row without the lock, so a start that gives up on the
      # bulk action may leave another run finishing that: the row waits for a
      # retry either way.
      assert was.status == :running or match?([{%{status: :pending}, _new}], moved),
             "a run wrote to a bulk action already #{was.status}"

      for {index, _value, pass} <- now.applied -- was.applied,
          do: assert(pass == run.pass, "row #{index} was applied outside its run's lock")

      holds!(%{state | now: now})
    end
  end

  # One row's change, by run `id`.
  defp moved(state, id, {%{status: same} = old, %{status: same} = new}) do
    assert new == %{old | attempts: old.attempts + 1}, "row #{old.index} changed: #{inspect(new)}"
    assert open?(old) and state.spec.mode == :per_row
    bumps = Map.get(state.bumps, old.index, [])
    assert id not in bumps, "run #{id} counted twice against row #{old.index}"

    %{
      state
      | bumps: Map.put(state.bumps, old.index, [id | bumps]),
        isolating: old.index,
        given_back?: false
    }
  end

  # Resolved alone, a row gets back the try that took, as it takes another in
  # phase 2, and is no longer the one running alone; unless another run holds
  # the lock, which leaves it named until the next start.
  defp moved(state, id, {%{status: :pending} = old, %{status: :resolved} = new}) do
    assert new.errors == []

    cond do
      new.attempts == old.attempts ->
        %{state | progressed?: true}

      locked?(state) ->
        %{
          take_back(state, id, old)
          | progressed?: true,
            given_back?: state.given_back? or state.isolating == old.index
        }

      true ->
        state |> take_back(id, old) |> progressed(old.index)
    end
  end

  defp moved(state, _id, {%{status: :resolved} = old, %{status: :succeeded} = new}) do
    assert new.attempts == old.attempts
    progressed(state, old.index)
  end

  defp moved(state, id, {%{status: status} = old, %{status: :failed} = new})
       when status in @open do
    assert new.attempts == old.attempts
    if crashed?(new), do: check_crashed(state, id, new)
    progressed(state, old.index)
  end

  defp moved(_state, id, {old, new}),
    do: flunk("run #{id} took a row from #{inspect(old)} to #{inspect(new)}")

  defp take_back(state, id, row),
    do: update_in(state.bumps[row.index], &List.delete(&1, id))

  defp progressed(%{isolating: index} = state, index),
    do: %{state | progressed?: true, isolating: nil}

  defp progressed(state, _index), do: %{state | progressed?: true}

  # A row fails as crashed once two runs died running it alone. A run is only
  # known to have died by another starting in its place, so among runs that
  # overlap one still going may be counted too, or one that stopped because
  # another held the lock. Without any, each one counted was killed, and none
  # by a shutdown.
  defp check_crashed(state, id, row) do
    counted = Map.get(state.bumps, row.index, [])
    assert row.attempts == @max_attempts
    assert id not in counted

    unless Enum.any?(counted, &state.runs[&1].overlapped?) or state.runs[id].overlapped? do
      assert Enum.all?(counted, &(state.runs[&1].ended == :killed)),
             "row #{row.index} failed as crashed, but not every run counted against it died"
    end
  end

  # What one transaction may do to several rows: only a chunk that succeeds
  # moves more than one, and none once the run has to run every row alone,
  # counting itself against the row first.
  defp check_together(state, id, moved) do
    assert match?([_, _ | _], moved) == false or
             Enum.all?(moved, fn {_old, new} -> new.status == :succeeded end)

    if isolating?(state, id) do
      for {_old, %{status: :succeeded} = new} <- moved do
        assert length(moved) == 1
        assert id in state.bumps[new.index]
      end
    end
  end

  # Whether run `id` must run every row alone: another run could have changed
  # that while it was under way.
  defp isolating?(state, id) do
    state.spec.mode == :per_row and state.now.stalled_starts >= @max_stalled and
      not state.runs[id].overlapped?
  end

  # What holds after every transaction.
  defp holds!(%{now: now} = state) do
    succeeded = for %{status: :succeeded} = row <- now.rows, do: row.index

    # Applied exactly once, with the input the row holds, and nothing else.
    assert Enum.map(now.applied, fn {index, value, _pass} -> {index, value} end) ==
             Enum.map(succeeded, &{&1, current(state, &1).value})

    assert now.rows_done == length(succeeded)

    for row <- now.rows do
      assert row.attempts == length(Map.get(state.bumps, row.index, []))
      check_outcome(row, current(state, row.index))
    end

    # A row failed in phase 1 stays named, which gives nothing back.
    assert now.isolating == state.isolating or
             (state.isolating == nil and not open?(row(now, now.isolating)))

    check_verdict(now.status, state)
    state
  end

  defp check_outcome(%{status: :succeeded}, input), do: assert(input.class == :good)

  defp check_outcome(%{status: :failed} = row, input) do
    unless crashed?(row) do
      assert input.class == :bad
      assert [%{message: message}] = row.errors
      assert message =~ "refused" and message =~ input.value
    end
  end

  defp check_outcome(row, _input), do: assert(row.errors == [])

  defp check_verdict(status, _state) when status in [:queued, :running, :cancelled], do: :ok

  defp check_verdict(:completed, %{now: now}),
    do: assert(Enum.all?(now.rows, &(&1.status == :succeeded)))

  defp check_verdict(:completed_with_errors, %{now: now, spec: spec}) do
    assert spec.mode == :per_row
    refute Enum.any?(now.rows, &open?/1)
    assert Enum.any?(now.rows, &(&1.status == :failed))
  end

  defp check_verdict(:failed, %{now: now, spec: spec} = state) do
    if spec.mode == :all_or_nothing, do: assert(now.rows_done == 0)

    case now.result do
      "crashed" ->
        :ok

      "atomic_phase1_failed" ->
        assert Enum.any?(now.rows, &(&1.status == :failed))

      "atomic_chunk_rolled_back" ->
        assert Enum.any?(now.rows, &(current(state, &1.index).class == :bad))
    end
  end

  # ── The end of a sequence ───────────────────────────────────────────────

  # However it was left, starts one after another bring a bulk action to its
  # verdict, in a number of them its rows that kill bound. Runs still live
  # stay where they are, as long as none holds the lock.
  defp settle(state) do
    state = Enum.reduce(state.live, state, &let_go(&2, &1))
    killers = Enum.count(state.now.rows, &(current(state, &1.index).class == :killer))
    state = Enum.reduce(1..(8 * (killers + 1)), state, fn _start, state -> run_open(state) end)
    assert state.now.status not in @runnable, "no verdict after #{8 * (killers + 1)} starts"
    state
  end

  defp run_open(%{now: %{status: status}} = state) when status in @runnable,
    do: command(:run, state)

  defp run_open(state), do: state

  # And whatever failed, one run completes it once its rows are corrected.
  # The runs left over wake up in a pass they didn't start, and write nothing.
  defp complete_with_corrections(%{now: %{status: status}} = state) when status in @retryable do
    corrected =
      for %{status: status} = row <- state.now.rows, status != :succeeded, into: %{} do
        {row.index, input(state, {:good, :reference})}
      end

    state = command(:run, state |> retry(corrected, state.shared) |> finish_live())
    assert state.now.status == :completed
  end

  defp complete_with_corrections(state), do: finish_live(state)

  defp finish_live(state), do: Enum.reduce(state.live, state, &finish(&2, &1))

  # ── Inputs ──────────────────────────────────────────────────────────────

  # The input a generated row runs with: `value` is what it applies, and
  # tells one input from every other.
  defp input(_state, :shared), do: :shared

  defp input(state, {class, place}) do
    prefix = %{good: "", bad: "bad:", killer: "kill:"}[class]
    unique = System.unique_integer([:positive])

    %{
      class: class,
      place: place,
      value: "#{prefix}#{unique}",
      owner_id: state.scope.current_user.id
    }
  end

  # What the row at `index` runs with now.
  defp current(state, index) do
    case state.inputs[index] do
      :shared -> state.shared
      own -> own
    end
  end

  defp engine_input(_state, :shared), do: %{}

  defp engine_input(_state, input) do
    value =
      case input do
        %{place: :plain, value: value} -> value
        %{place: :reference, value: value} -> {:resolve, EchoResolver, value}
        %{class: :bad, value: value} -> {:resolve, RefusingResolver, value}
        %{class: :killer, value: value} -> {:resolve, KillingResolver, value}
      end

    %{value: value, owner_id: input.owner_id}
  end

  # ── The bulk action ─────────────────────────────────────────────────────

  # Runs `fun` with the state of a bulk action just submitted, of an owner of
  # its own, and deletes both.
  defp in_a_bulk_action(spec, fun) do
    :ok = checkout()
    tag = "lifecycle#{System.unique_integer([:positive])}"
    handler = {__MODULE__, tag}

    user =
      Ash.create!(User, %{name: "Lifecycle", email: "#{tag}@example.test"},
        action: :create_super,
        authorize?: false
      )

    :telemetry.attach(
      handler,
      [:ash_bulk_durable, :test, :repo, :query],
      &__MODULE__.safepoint/4,
      self()
    )

    try do
      spec |> submit!(Scope.new(actor: user)) |> fun.()
    after
      :telemetry.detach(handler)
      kill_runs()
      user_id = Ecto.UUID.dump!(user.id)
      Repo.query!("DELETE FROM bulk_actions WHERE user_id = $1", [user_id])
      Repo.query!("DELETE FROM stress_applied WHERE owner_id = $1", [user_id])
      Repo.query!("DELETE FROM users WHERE id = $1", [user_id])
      Sandbox.checkin(Repo)
    end
  end

  # The runs a failure left behind.
  defp kill_runs do
    {:monitors, monitors} = Process.info(self(), :monitors)

    for {:process, pid} <- monitors do
      Process.exit(pid, :kill)
      assert_receive {:DOWN, _monitor, :process, ^pid, _reason}, 5_000
    end
  end

  defp submit!(spec, scope) do
    state = %{
      spec: spec,
      scope: scope,
      runs: %{},
      live: [],
      bumps: %{},
      isolating: nil,
      given_back?: false,
      started?: false,
      progressed?: false,
      shut_down?: false
    }

    shared = input(state, {spec.shared, :plain})

    inputs =
      for {row, index} <- Enum.with_index(spec.rows), into: %{}, do: {index, input(state, row)}

    rows =
      for {_index, input} <- Enum.sort(inputs) do
        if input == :shared, do: %{}, else: %{input: engine_input(state, input)}
      end

    {:ok, bulk_action} =
      Core.create(Applied, :apply, rows,
        scope: scope,
        mode: spec.mode,
        chunk_size: spec.chunk_size,
        input: engine_input(state, shared)
      )

    state = Map.merge(state, %{bulk_action: bulk_action, shared: shared, inputs: inputs})
    holds!(Map.put(state, :now, read(state)))
  end

  defp checkout, do: Sandbox.checkout(Repo, sandbox: false, ownership_timeout: :infinity)

  # The bulk action, its rows and what they applied, as committed.
  defp read(%{bulk_action: %{id: id}, scope: scope}) do
    bulk_action = Ash.get!(BulkAction, id, authorize?: false)
    rows = ordered_rows(id)

    %{rows: applied} =
      Repo.query!(
        "SELECT row_index, value, pass FROM stress_applied WHERE owner_id = $1 ORDER BY 1, 2",
        [Ecto.UUID.dump!(scope.current_user.id)]
      )

    isolating = Enum.find(rows, &(&1.id == bulk_action.isolating_row_id))

    bulk_action
    |> Map.take([:status, :pass, :rows_done, :stalled_starts, :shutdown_stopped])
    |> Map.merge(%{
      isolating: isolating && isolating.row_index,
      result: bulk_action.result["reason"],
      applied: Enum.map(applied, &List.to_tuple/1),
      rows:
        for row <- rows do
          %{
            index: row.row_index,
            status: row.status,
            attempts: row.attempts,
            errors: List.wrap(row.error)
          }
        end
    })
  end

  defp ordered_rows(id) do
    Row
    |> Ash.Query.filter(bulk_action_id == ^id)
    |> Ash.Query.sort(row_index: :asc)
    |> Ash.read!(authorize?: false)
  end

  defp row_id(state, index), do: Enum.at(ordered_rows(state.bulk_action.id), index).id
  defp row(now, index), do: Enum.at(now.rows, index)
  defp open?(row), do: row.status in @open
  defp crashed?(row), do: match?([%{error: %CrashedRowError{}}], row.errors)
end
