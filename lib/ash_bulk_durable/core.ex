defmodule AshBulkDurable.Core do
  @moduledoc """
  The engine's core: durable bulk actions kept as `BulkAction` and `Row`
  records and run by `AshBulkDurable.Core.Worker`, which a poller on each
  node (`AshBulkDurable.Core.Poller`) starts. A row is a target and an input;
  where the rows came from is the caller's. Ash and Postgres only; nothing
  here names a layer above it.

  ## Configuration

      config :ash_bulk_durable,
        bulk_action_resource: MyApp.BulkActions.BulkAction,
        row_resource: MyApp.BulkActions.Row,
        owner_module: MyApp.BulkActions.Owner,
        storage: MyApp.BulkActions.Storage

  Staged files live under `:staging_prefix`, `bulk-staging/` by default
  (`AshBulkDurable.Core.StagedFiles`).

  `check_config!/0` checks them; the poller's child spec calls it, so a node
  missing one fails at boot.
  """

  require Ash.Expr
  require Logger
  import Ash.Expr, only: [expr: 1]

  alias AshBulkDurable.Core.{
    BulkActionLock,
    Introspection,
    Owner,
    Poller,
    PurgeStaleStaging,
    Retry,
    Runner,
    StagedFiles,
    Storage
  }

  @doc """
  Creates a bulk action running `action` of `resource` over `rows`, an
  enumerable, writing the bulk action and its rows in one transaction. A
  bulk action holds at most `:max_rows` rows (`100_000` by default): one of
  more is refused with nothing written, and no more of a stream is read than
  it takes to go over the cap. A row is
  `%{target:, input:, metadata:, error:}`, every key optional (see
  `AshBulkDurable.Core.Runner`). Returns `{:ok, bulk_action}`, or `{:error,
  error}` with nothing written. The bulk action is `:queued`; this node's
  poller is nudged to start it (`AshBulkDurable.Core.Poller.nudge/0`), unless
  the call ran inside a transaction of the caller's, when the next poll
  starts it.

  Options:

    * `:scope` (required) — who runs it; its owner keeps the bulk action.
    * `:tenant` — the tenant it acts in, which a row whose target names none
      acts in; without one, the tenant `scope` acts in now. Kept, so a run
      or a retry acts there wherever the owner has moved to since.
    * `:input` — the input a row with none of its own runs with, stored once;
      a row's own replaces it rather than merging into it.
    * `:mode` — `:per_row` (default) or `:all_or_nothing`.
    * `:chunk_size` — rows a per-row bulk action commits per batch.
    * `:staged_files` — `%{name => storage_key}`, or a list of `{name,
      storage_key}` pairs: files staged for the resolvers, deleted once the
      bulk action no longer needs them. Every key must be the owner's, under
      `<staging_prefix><owner>/` (`AshBulkDurable.Core.StagedFiles`), or
      nothing is written.
    * `:metadata` — a map kept on the bulk action and never read here.

  Raises `ArgumentError` when `resource` is not an Ash resource or has no
  `action`.
  """
  def create(resource, action, rows, opts) do
    action = action!(resource, action)
    rows = take_rows(rows)
    scope = Keyword.fetch!(opts, :scope)
    owner = Owner.worker_key(scope)
    staged_files = Keyword.get(opts, :staged_files) || %{}

    with :ok <- StagedFiles.check(staged_files, owner) do
      Ash.create(
        config(:bulk_action_resource),
        %{
          user_id: owner,
          resource_name: Introspection.resource_name(resource),
          action_name: action.name,
          action_type: action.type,
          tenant: Keyword.get_lazy(opts, :tenant, fn -> Runner.scope_tenant(scope) end),
          input: opts |> Keyword.get(:input) |> Runner.stored_input(),
          staged_files: Map.new(staged_files),
          metadata: Keyword.get(opts, :metadata, %{}),
          total_rows: length(rows),
          mode: Keyword.get(opts, :mode, :per_row),
          chunk_size:
            Keyword.get_lazy(opts, :chunk_size, fn -> config(:default_chunk_size, 50) end),
          rows: rows
        },
        action: :create,
        authorize?: false
      )
      |> Poller.nudge_after()
    end
  end

  @doc false
  # The most rows a bulk action holds; `ValidateMaxRows` refuses more.
  def max_rows, do: config(:max_rows, 100_000)

  @doc false
  # The first `max_rows/0` + 1 of `rows`: enough for the create to refuse
  # an enumerable over the cap without reading the rest of it.
  def take_rows(rows), do: Enum.take(rows, max_rows() + 1)

  defp action!(resource, action) do
    unless Ash.Resource.Info.resource?(resource),
      do: raise(ArgumentError, "#{inspect(resource)} is not an Ash resource")

    Ash.Resource.Info.action(resource, action) ||
      raise ArgumentError, "#{inspect(resource)} has no action #{inspect(action)}"
  end

  @doc """
  Abandons `bulk_action`: its rows that have not succeeded are never run,
  and it frees its owner to start another. Only a bulk action that finished
  with failed rows, or failed outright, is abandoned; one queued or running,
  or already completed or cancelled, is refused, as is one `scope`'s owner
  does not own. Returns `{:ok, bulk_action}` or `{:error, error}`.

  The cancel is a verdict, so it is written under the bulk action lock
  (`AshBulkDurable.Core.BulkActionLock`), its status read there. One whose
  lock another transaction holds, such as a retry's, is refused at once
  rather than waiting for it; so is one its caller does not own, before
  anything is written. Once the cancel commits, the bulk action's staged
  files are deleted (`AshBulkDurable.Core.PurgeStaleStaging.delete_staging/1`),
  unless it ran inside a transaction of the caller's, which could still roll
  back, or storage fails: the daily sweep then reclaims them.
  """
  def abandon(bulk_action, opts) do
    owner = Owner.worker_key(Keyword.fetch!(opts, :scope))
    resource = config(:bulk_action_resource)
    callers_transaction? = AshPostgres.DataLayer.Info.repo(resource, :mutate).in_transaction?()

    case Ash.transaction([resource], fn -> cancel(bulk_action, owner, resource) end) do
      {:ok, {:ok, cancelled}} ->
        unless callers_transaction?, do: delete_staging(cancelled)
        {:ok, cancelled}

      {:ok, {:error, _error} = refused} ->
        refused

      {:error, _error} = failed ->
        failed
    end
  end

  @abandonable [:completed_with_errors, :failed]

  # A refusal is returned as the transaction's value, nothing written; a
  # failed write rolls back.
  defp cancel(bulk_action, owner, resource) do
    case BulkActionLock.lock(bulk_action.id, @abandonable, filter: expr(user_id == ^owner)) do
      {:ok, locked} ->
        case Ash.update(locked, %{result: :cancelled}, action: :mark_finished, authorize?: false) do
          {:ok, cancelled} -> {:ok, cancelled}
          {:error, error} -> Ash.DataLayer.rollback([resource], error)
        end

      :none ->
        {:error,
         Ash.Error.to_error_class(
           Ash.Error.Changes.StaleRecord.exception(
             resource: resource,
             filter: %{id: bulk_action.id, status: @abandonable, user_id: owner}
           )
         )}
    end
  end

  # Best-effort: the cancel stands whatever storage does.
  defp delete_staging(bulk_action) do
    PurgeStaleStaging.delete_staging(bulk_action)
  rescue
    error ->
      Logger.warning(
        "could not delete the staged files of abandoned bulk action #{bulk_action.id}, " <>
          "the daily sweep will: " <> Exception.message(error)
      )
  end

  @doc "Reruns the rows that have not succeeded; see `AshBulkDurable.Core.Retry.retry/2`."
  defdelegate retry(bulk_action, opts), to: Retry

  @doc "Reruns one failed row alone; see `AshBulkDurable.Core.Retry.retry_row/2`."
  defdelegate retry_row(row, opts), to: Retry

  @doc "The rows that have not succeeded; see `AshBulkDurable.Core.Retry.open_rows/1`."
  defdelegate open_rows(bulk_action), to: Retry

  @doc """
  The `:action_source` a bulk action's writes carry in their context, and
  that a screen asking `Ash.can?` on its behalf passes too, so one policy
  answers both.
  """
  def action_source, do: :ash_bulk_durable

  @required [
    bulk_action_resource: {:resource, AshBulkDurable.Core.Resource.BulkAction},
    row_resource: {:resource, AshBulkDurable.Core.Resource.Row},
    owner_module: {:behaviour, Owner},
    storage: {:behaviour, Storage}
  ]

  @doc """
  Raises `ArgumentError` unless the config names what the engine needs: a
  `:bulk_action_resource` and a `:row_resource`, Ash resources using the
  `AshBulkDurable.Core.Resource.BulkAction` and
  `AshBulkDurable.Core.Resource.Row` extensions, an `:owner_module`
  implementing `AshBulkDurable.Core.Owner` and a `:storage` module
  implementing `AshBulkDurable.Core.Storage`, which must accept its own
  configuration (`c:AshBulkDurable.Core.Storage.check_config/1`). A
  `:staging_prefix`, when set, must be a plain key ending in `/`
  (`AshBulkDurable.Core.StagedFiles.root/0`).

  A module counts as implementing a behaviour when it exports its required
  callbacks, whether or not it declares `@behaviour`.
  """
  @spec check_config!() :: :ok
  def check_config! do
    Enum.each(@required, fn {key, kind} -> check_config!(key, config(key), kind) end)
    StagedFiles.root()
    Storage.check_config!()
  end

  defp check_config!(key, nil, _kind) do
    raise ArgumentError,
          "ash_bulk_durable: the `#{inspect(key)}` config is not set; see " <>
            "`AshBulkDurable.Core`'s moduledoc:\n\n" <>
            "    config :ash_bulk_durable, #{key}: MyApp.BulkActions.#{example(key)}\n"
  end

  defp check_config!(key, module, {:resource, extension}) do
    unless is_atom(module) and Ash.Resource.Info.resource?(module) and
             extension in Spark.extensions(module) do
      raise ArgumentError,
            "ash_bulk_durable: the `#{inspect(key)}` config names #{inspect(module)}, " <>
              "which is not an Ash resource using the #{inspect(extension)} extension"
    end
  end

  defp check_config!(key, module, {:behaviour, behaviour}) do
    missing =
      if is_atom(module) and Code.ensure_loaded?(module) do
        callbacks = behaviour.behaviour_info(:callbacks)
        optional = behaviour.behaviour_info(:optional_callbacks)

        Enum.reject(callbacks -- optional, fn {name, arity} ->
          function_exported?(module, name, arity)
        end)
      else
        :not_loaded
      end

    case missing do
      [] ->
        :ok

      :not_loaded ->
        raise ArgumentError,
              "ash_bulk_durable: the `#{inspect(key)}` config names #{inspect(module)}, " <>
                "which is not a module that could be loaded"

      missing ->
        raise ArgumentError,
              "ash_bulk_durable: the `#{inspect(key)}` config names #{inspect(module)}, " <>
                "which does not implement #{inspect(behaviour)}: it lacks " <>
                Enum.map_join(missing, ", ", fn {name, arity} -> "#{name}/#{arity}" end)
    end
  end

  defp example(:bulk_action_resource), do: "BulkAction"
  defp example(:row_resource), do: "Row"
  defp example(:owner_module), do: "Owner"
  defp example(:storage), do: "Storage"

  @doc "Reads one `ash_bulk_durable` config key."
  @spec config(atom(), term()) :: term()
  def config(key, default \\ nil), do: Application.get_env(:ash_bulk_durable, key, default)
end
