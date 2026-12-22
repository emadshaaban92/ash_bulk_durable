defmodule AshBulkDurable.Core.HalvingPropertyTest do
  @moduledoc """
  Halving a failed chunk is only a cheaper way to run its rows alone. For any
  rows, chunk size and `:halving_min_rows`, it must leave the rows, errors and
  records that row by row (`halving_min_rows: 0`) leaves, for at most a few
  transactions more.

  `PROPERTY_RUNS` sets how many bulk actions are generated, 30 by default.
  `mix test --seed` replays a failure.
  """
  # `:halving_min_rows` is the application's.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import AshBulkDurable.DataCase, only: [create_super_user: 0]
  import Ecto.Query, only: [from: 2]

  require Ash.Query

  alias AshBulkDurable.Core.Worker
  alias AshBulkDurable.Test.{BulkAction, Region, Repo, Row, Scope}
  alias Ecto.Adapters.SQL.Sandbox

  @max_runs "PROPERTY_RUNS" |> System.get_env("30") |> String.to_integer()

  setup do
    on_exit(fn -> Application.delete_env(:ash_bulk_durable, :halving_min_rows) end)
  end

  # About half a second each on a laptop, and more while a failure shrinks.
  @tag timeout: @max_runs * 10_000
  property "halving leaves what row by row leaves, for a few transactions more at most" do
    check all rows <- rows(),
              chunk_size <- one_of([constant(64), integer(1..64)]),
              # 1 halves down to single rows, and 8 is the default.
              min <- frequency([{3, constant(1)}, {1, constant(8)}, {2, integer(1..10)}]),
              max_runs: @max_runs do
      halved = run!(rows, chunk_size, min)
      by_row = run!(rows, chunk_size, 0)

      assert halved.outcome == by_row.outcome
      assert halved.records == by_row.records
      assert halved.bulk_action == by_row.bulk_action

      # Both against what the rows themselves say, in case both are wrong.
      expected = expected(rows)
      assert Enum.map(halved.outcome, fn {status, _error} -> status end) == expected
      assert halved.bulk_action.rows_done == Enum.count(expected, &(&1 == :succeeded))

      assert length(halved.chunks) == length(by_row.chunks)

      for {halved, by_row} <- Enum.zip(halved.chunks, by_row.chunks) do
        assert Map.delete(halved, :transactions) == Map.delete(by_row, :transactions)
        assert halved.transactions <= by_row.transactions + 2 * splits(halved.rows_in_chunk, min)
      end
    end
  end

  # A row is `{code, valid?}`. Its code is its own, one a region already has,
  # or one of three it may share with other rows, of which the first to commit
  # takes it: which rows fail then depends on the order they commit in. An
  # invalid row fails before it reaches the database, taking no code. Most
  # bulk actions have few bad rows, where halving goes deepest.
  defp rows do
    bind(member_of([1, 5, 30]), fn good ->
      row =
        frequency([
          {good, constant({:own, true})},
          {1, tuple({one_of([constant(:taken), integer(1..3)]), boolean()})}
        ])

      row |> list_of(min_length: 1, max_length: 64) |> resize(64)
    end)
  end

  # What running the rows one after the other gives.
  defp expected(rows) do
    {statuses, _taken} =
      Enum.map_reduce(rows, [:taken], fn {code, valid?}, taken ->
        cond do
          not valid? or code in taken -> {:failed, taken}
          code == :own -> {:succeeded, taken}
          true -> {:succeeded, [code | taken]}
        end
      end)

    statuses
  end

  # How many times a set of `count` rows can split before row by row takes
  # over. Each split may cost the two tries of its halves, and nothing else
  # that row by row would not have spent.
  defp splits(count, min) when count <= min, do: 0
  defp splits(count, min), do: 1 + splits(count - div(count, 2), min)

  # Runs `rows` as a bulk action of its own, and gives what it left. Each has
  # its own sandbox: one for them all would outlive the time a test may hold
  # a connection, were there many.
  defp run!(rows, chunk_size, min) do
    owner = Sandbox.start_owner!(Repo, shared: true)

    try do
      run_sandboxed!(rows, chunk_size, min)
    after
      Sandbox.stop_owner(owner)
    end
  end

  # What it gives has the tag taken out, so that two runs compare.
  defp run_sandboxed!(rows, chunk_size, min) do
    Application.put_env(:ash_bulk_durable, :halving_min_rows, min)
    tag = "h#{System.unique_integer([:positive])}h"
    # An owner of its own, since one may have one unresolved bulk action.
    scope = Scope.new(actor: create_super_user())

    Ash.create!(Region, input(tag, :taken, true, "before"), authorize?: false)

    inputs =
      for {{code, valid?}, index} <- Enum.with_index(rows), do: input(tag, code, valid?, index)

    {:ok, bulk_action} =
      AshBulkDurable.bulk_create(inputs, Region, :create_counted,
        scope: scope,
        chunk_size: chunk_size
      )

    {result, chunks} = with_chunks(bulk_action, fn -> Worker.run_now(bulk_action.id) end)
    assert result == :ok

    %{
      outcome: outcome(bulk_action, tag),
      records: records(tag),
      bulk_action:
        BulkAction
        |> Ash.get!(bulk_action.id, authorize?: false)
        |> Map.take([:status, :result, :rows_done]),
      chunks: chunks
    }
  end

  defp input(tag, code, valid?, index) do
    %{
      code: if(code == :own, do: "#{tag}-own-#{index}", else: "#{tag}-#{code}"),
      name: "#{tag} name #{index}",
      native_name: if(valid?, do: "#{tag} native #{index}", else: "refused")
    }
  end

  defp outcome(bulk_action, tag) do
    Row
    |> Ash.Query.filter(bulk_action_id == ^bulk_action.id)
    |> Ash.Query.sort(row_index: :asc)
    |> Ash.read!(authorize?: false)
    |> Enum.map(&{&1.status, &1.error |> inspect() |> String.replace(tag, "TAG")})
  end

  # Names carry the row's index, so they say which row took a shared code.
  defp records(tag) do
    from(region in "regions",
      where: like(region.code, ^"#{tag}-%"),
      select: {region.code, region.name}
    )
    |> Repo.all()
    |> Enum.map(fn {code, name} ->
      {String.replace(code, tag, "TAG"), String.replace(name, tag, "TAG")}
    end)
    |> Enum.sort()
  end

  # What `fun` gives, and the measurements of the bulk action's chunks in the
  # order they ran. The worker runs in this process, and so does the handler.
  defp with_chunks(%{id: id}, fun) do
    handler = "halving-property-#{id}"
    test_pid = self()

    :telemetry.attach(
      handler,
      [:ash_bulk_durable, :chunk, :stop],
      fn _event, measurements, metadata, _config ->
        if metadata.bulk_action_id == id, do: send(test_pid, {:chunk, id, measurements})
      end,
      nil
    )

    result = fun.()
    :telemetry.detach(handler)
    {result, chunks(id)}
  end

  defp chunks(id) do
    receive do
      {:chunk, ^id, measurements} ->
        [
          Map.take(measurements, [:rows_in_chunk, :rows_succeeded, :rows_failed, :transactions])
          | chunks(id)
        ]
    after
      0 -> []
    end
  end
end
