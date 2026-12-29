defmodule AshBulkDurable.Sheet.ErrorsSheet do
  @moduledoc """
  The rows of a bulk action that have not succeeded, as a sheet to correct
  and upload again, whatever the bulk action started from. Shaped by the
  action, not by any original file: `row_id`, `last_error`, then one column
  per input a field handler claims, named for the input. A relationship
  looked up by a composite identity takes a column per key (`owner_id.code`),
  and a row found by an identity shows its lookup the same way, a key the
  action also takes sharing that input's column. A row naming its tenant by a
  lookup shows it under `tenant.<identity>`.

  A cell reads back only where it differs from what the sheet showed, so an
  input a row never had stays unsent however blank its cell, and a row with
  nothing changed reruns as it is. A changed cell goes through its field's
  handler, as a cell of any sheet does; a column the sheet no longer has
  changes nothing.

  A cell a handler refused reached no input, so a refused row shows it from
  the sheet it came from, or from what was typed when a correction was the
  one refused, and always reads it back: whatever else a correction changes,
  the row reopens only once that cell gets past its handler. What was typed is
  kept in the row's metadata, under `"errors_sheet"`, beside the sheet row it
  came from.
  """

  import AshBulkDurable.Core.Reference, only: [is_composite: 1]

  alias AshBulkDurable.{Core, Sheet}
  alias AshBulkDurable.Core.{Introspection, Reference, Runner}
  alias AshBulkDurable.Sheet.{Mapping, PrepareContext}

  @row_id "row_id"
  @error "last_error"

  # Where a row's metadata keeps the cells a correction had refused, by the
  # errors sheet's columns. A map, so no source sheet's cell reads as it.
  @typed "errors_sheet"

  @doc """
  The errors sheet of `bulk_action`, a `%AshBulkDurable.Sheet{}`.

  `:error` words a row's stored errors for its `last_error` cell; by default
  each reads as the message stored with it. An all-or-nothing failure rolled
  its row back, so that row shows the bulk action's error.
  """
  def build(bulk_action, opts \\ []) do
    rows = Core.open_rows(bulk_action)
    readable!([bulk_action | rows])
    mapping = mapping(bulk_action, rows)
    word = Keyword.get(opts, :error, &messages/1)
    sheet_rows = Enum.map(rows, &{&1, cells(mapping, bulk_action, &1)})

    %Sheet{
      headers: [@row_id, @error | columns(mapping, sheet_rows)],
      rows:
        Enum.map(sheet_rows, fn {row, cells} ->
          Map.merge(cells, %{@row_id => row.id, @error => word.(error(bulk_action, row))})
        end)
    }
  end

  defp readable!(records) do
    with {:error, :gone} <- Introspection.readable(records) do
      raise ArgumentError, "a row stored what no longer decodes, so it has no cells to show"
    end
  end

  @doc "`row`'s cells that hold something, `%{column => cell}`."
  def cells(bulk_action, row), do: cells(mapping(bulk_action, [row]), bulk_action, row)

  @doc """
  What `sheet`, a corrected errors sheet, changes: `{:ok, %{row_id =>
  correction}}` for `AshBulkDurable.Core.retry/2`'s `:rows`, a row with
  nothing changed having an empty one, `{:error, :gone}` when the bulk
  action's resource or action no longer exists, or `{:error, term}` when a
  handler's `prepare/2` refuses it. Handlers read it in the bulk action's
  tenant, the one its rows run in, as `scope`.
  """
  def corrections(bulk_action, %Sheet{rows: sheet_rows}, scope) do
    with :ok <- Introspection.runnable(bulk_action),
         rows = Core.open_rows(bulk_action),
         mapping = mapping(bulk_action, rows),
         context = %PrepareContext{scope: scope, tenant: bulk_action.tenant},
         {:ok, prepared} <- Mapping.prepare(mapping, context) do
      by_id = Map.new(rows, &{&1.id, &1})

      try do
        {:ok,
         Map.new(sheet_rows, fn sheet_row ->
           row = Map.get(by_id, sheet_row[@row_id])
           correction = correction(row, mapping, prepared, bulk_action, sheet_row, context)
           {sheet_row[@row_id], correction}
         end)}
      after
        Mapping.finish(prepared)
      end
    end
  end

  # ── Reading a corrected row back ─────────────────────────────────────────

  defp correction(nil, _mapping, _prepared, _bulk_action, _sheet_row, _context), do: %{}

  defp correction(row, mapping, prepared, bulk_action, sheet_row, context) do
    shown = cells(mapping, bulk_action, row)
    # A column the sheet no longer has reads as it showed, blank or not.
    blank =
      for field <- Mapping.fields(mapping),
          column <- field_columns(field, mapping),
          into: %{},
          do: {column, ""}

    sheet_row = blank |> Map.merge(shown) |> Map.merge(sheet_row)

    %{}
    |> put_input(row, mapping, prepared, bulk_action, {sheet_row, shown}, context)
    |> put_lookup(row, mapping, {sheet_row, shown})
    |> put_tenant(row, {sheet_row, shown})
  end

  defp put_input(correction, row, mapping, prepared, bulk_action, {sheet_row, shown}, context) do
    refused = refused_cells(row, bulk_action, mapping)

    case Enum.filter(prepared, &read_back?(&1, refused, mapping, sheet_row, shown)) do
      [] ->
        correction

      changed ->
        read =
          for prepared <- changed do
            {input, errors} =
              Mapping.input(mapping, [prepared], context, sheet_row, row.row_index)

            {prepared, input, errors}
          end

        input = for {_prepared, input, _errors} <- read, pair <- input, into: %{}, do: pair

        correction
        |> Map.put(:input, corrected_input(row, bulk_action, changed, input))
        |> put_errors(row, Enum.reject(read, &match?({_, _, []}, &1)), mapping, sheet_row)
    end
  end

  defp read_back?({field, _handler, _state}, refused, mapping, sheet_row, shown) do
    field
    |> field_columns(mapping)
    |> Enum.any?(&(is_map_key(refused, &1) or changed?(&1, sheet_row, shown)))
  end

  defp put_errors(correction, _row, [], _mapping, _sheet_row), do: correction

  # What was refused this time is all the next sheet must show: every cell
  # refused before was read again.
  defp put_errors(correction, row, refused, mapping, sheet_row) do
    columns =
      Enum.flat_map(refused, fn {{field, _, _}, _, _} -> field_columns(field, mapping) end)

    correction
    |> Map.put(:error, Enum.flat_map(refused, &elem(&1, 2)))
    |> Map.put(:metadata, Map.put(row.metadata, @typed, Map.take(sheet_row, columns)))
  end

  # A `:skip` sends nothing, so what the row had under a changed field goes.
  defp corrected_input(row, bulk_action, changed, input) do
    keys = Enum.flat_map(changed, &key_forms(Mapping.input_key(elem(&1, 0))))

    row
    |> Runner.input(bulk_action.input)
    |> Map.drop(keys)
    |> Map.merge(input)
  end

  defp key_forms(key), do: [key, to_string(key)]

  defp changed?(column, sheet_row, shown) do
    case Map.fetch(sheet_row, column) do
      {:ok, cell} -> cell != Map.get(shown, column, "")
      :error -> false
    end
  end

  defp put_lookup(correction, row, mapping, {sheet_row, shown}) do
    %{target: target} = row

    if Runner.found_by_identity?(target, mapping.resource) do
      case corrected_lookup(target.lookup, sheet_row, shown) do
        lookup when lookup == target.lookup -> correction
        lookup -> Map.put(correction, :lookup, lookup)
      end
    else
      correction
    end
  end

  defp put_tenant(correction, %{target: %{tenant: tenant}}, {sheet_row, shown}) do
    with {column, value} <- tenant_cell(tenant),
         corrected when corrected != value <- corrected_key(column, value, sheet_row, shown) do
      Map.put(correction, :tenant, put_elem(tenant, 3, corrected))
    else
      _unchanged -> correction
    end
  end

  defp put_tenant(correction, _row, _sheets), do: correction

  defp corrected_lookup(lookup, sheet_row, shown) do
    Map.new(lookup, fn
      {key, nested} when is_composite(nested) ->
        {key,
         Map.new(nested, fn {sub_key, value} ->
           {sub_key, corrected_key("#{key}.#{sub_key}", value, sheet_row, shown)}
         end)}

      {key, value} ->
        {key, corrected_key(to_string(key), value, sheet_row, shown)}
    end)
  end

  # A key sharing an input's column follows it only when the two agreed: an
  # update that renames a record shows the new name, not the one it looks up.
  defp corrected_key(column, value, sheet_row, shown) do
    if Map.get(shown, column) == cell(value) and changed?(column, sheet_row, shown),
      do: Map.fetch!(sheet_row, column),
      else: value
  end

  # ── Writing a row out ────────────────────────────────────────────────────

  defp columns(mapping, sheet_rows) do
    inputs =
      mapping
      |> Mapping.fields()
      |> Enum.flat_map(&field_columns(&1, mapping))

    lookups = Enum.flat_map(sheet_rows, fn {_row, cells} -> Map.keys(cells) end)

    (inputs ++ lookups) |> Enum.uniq() |> Enum.sort()
  end

  defp field_columns(%{field: %{name: name}}, mapping) do
    case Map.fetch!(mapping.columns, name) do
      %{} = columns -> Map.values(columns)
      column -> [column]
    end
  end

  defp cells(mapping, bulk_action, row) do
    input = row |> Runner.input(bulk_action.input) |> Map.new(fn {k, v} -> {to_string(k), v} end)

    mapping
    |> Mapping.fields()
    |> Enum.reduce(lookup_cells(row.target, mapping.resource), fn field, cells ->
      case Map.fetch(input, to_string(Mapping.input_key(field))) do
        {:ok, value} -> Map.merge(cells, input_cells(mapping, field, value))
        :error -> cells
      end
    end)
    |> Map.merge(row |> refused_cells(bulk_action, mapping) |> Map.reject(&match?({_, ""}, &1)))
  end

  # The cells of a refused row's fields that gave no input, blank ones too, by
  # column: what a correction had refused, or, on a row none has corrected,
  # what its source sheet has under the columns it mapped.
  defp refused_cells(%{refused: true, metadata: metadata} = row, bulk_action, mapping) do
    input = row |> Runner.input(bulk_action.input) |> Map.keys() |> Enum.map(&to_string/1)

    left_out =
      mapping |> Mapping.fields() |> Enum.reject(&(to_string(Mapping.input_key(&1)) in input))

    case metadata do
      %{@typed => %{} = typed} ->
        Map.take(typed, Enum.flat_map(left_out, &field_columns(&1, mapping)))

      _source_row ->
        source_cells(left_out, metadata, bulk_action, mapping)
    end
  end

  defp refused_cells(_row, _bulk_action, _mapping), do: %{}

  defp source_cells(fields, source_row, bulk_action, mapping) do
    source = Mapping.from_bulk_action(bulk_action).columns

    for %{field: %{name: name}} <- fields,
        {sheet_column, column} <- column_pairs(mapping.columns[name], source[name]),
        is_map_key(source_row, column),
        into: %{},
        do: {sheet_column, source_row[column]}
  end

  # `{errors sheet column, column of the sheet the row came from}`.
  defp column_pairs(%{} = sheet_columns, %{} = columns) do
    for {key, column} <- columns, is_map_key(sheet_columns, key) do
      {Map.fetch!(sheet_columns, key), column}
    end
  end

  defp column_pairs(sheet_column, column) when is_binary(sheet_column) and is_binary(column),
    do: [{sheet_column, column}]

  defp column_pairs(_sheet_column, _column), do: []

  defp input_cells(mapping, field, value) do
    columns = Map.fetch!(mapping.columns, field.field.name)

    case {columns, Sheet.handler_for(field).to_cell(field, value)} do
      {%{} = columns, %{} = cells} ->
        for {key, cell} <- cells, cell != "", into: %{}, do: {Map.fetch!(columns, key), cell}

      # No key to file a value under that names no lookup. The cell reads back
      # as unchanged, so the row keeps the value.
      {%{}, _plain} ->
        %{}

      {_column, ""} ->
        %{}

      {column, cell} ->
        %{column => cell}
    end
  end

  defp lookup_cells(target, resource) do
    if Runner.found_by_identity?(target, resource) do
      target.lookup |> Enum.flat_map(&lookup_cell/1) |> Map.new()
    else
      %{}
    end
    |> Map.merge(tenant_cells(target))
  end

  defp tenant_cells(%{tenant: tenant}) do
    case tenant_cell(tenant) do
      {column, value} -> %{column => cell(value)}
      nil -> %{}
    end
  end

  defp tenant_cells(_target), do: %{}

  # A tenant named by one key: `nil` for a value, which has no cell to correct.
  defp tenant_cell({:lookup, _resource, identity, value}) when not is_composite(value),
    do: {"tenant.#{identity}", value}

  defp tenant_cell({:lookup, _resource, identity, value, _opts}) when not is_composite(value),
    do: {"tenant.#{identity}", value}

  defp tenant_cell(_tenant), do: nil

  defp lookup_cell({key, nested}) when is_composite(nested),
    do: Enum.map(nested, fn {sub_key, value} -> {"#{key}.#{sub_key}", cell(value)} end)

  defp lookup_cell({key, value}), do: [{to_string(key), cell(value)}]

  defp cell(value), do: Sheet.FieldHandler.cell(value)

  defp error(%{result: %{"row_index" => index}} = bulk_action, %{row_index: index, error: nil}),
    do: bulk_action.error

  defp error(_bulk_action, row), do: row.error

  defp messages(nil), do: ""
  defp messages(stored), do: Enum.map_join(stored, "; ", & &1.message)

  # ── The mapping an errors sheet reads with ───────────────────────────────

  # Every input its own column. A `belongs_to` reads as its relationship
  # where the identity it was looked up by is known, from the sheet the bulk
  # action started from or the references its rows hold, and otherwise as the
  # plain key it was given.
  defp mapping(bulk_action, rows) do
    stored = Mapping.from_bulk_action(bulk_action)
    rel_identities = Map.merge(stored.rel_identities, referenced(stored, bulk_action, rows))

    %{
      stored
      | identity: nil,
        rel_identities: rel_identities,
        columns: input_columns(stored, rel_identities)
    }
  end

  defp referenced(mapping, bulk_action, rows) do
    for row <- rows,
        {key, value} <- Runner.input(row, bulk_action.input),
        Reference.reference?(value),
        relationship = belongs_to(mapping.resource, key),
        relationship != nil,
        identity = identity_of(value),
        into: %{},
        do: {relationship.name, identity}
  end

  defp identity_of({:lookup, _resource, identity, _values}), do: identity
  defp identity_of({:lookup, _resource, identity, _values, _opts}), do: identity
  defp identity_of(_reference), do: nil

  defp input_columns(%{resource: resource, action: action}, rel_identities) do
    resource
    |> Ash.Resource.Info.action_inputs(action.name)
    |> Enum.filter(&is_atom/1)
    |> Map.new(fn name ->
      relationship = belongs_to(resource, name)

      case relationship && Map.get(rel_identities, relationship.name) do
        nil -> {name, to_string(name)}
        identity -> {relationship.name, relationship_columns(name, relationship, identity)}
      end
    end)
  end

  defp relationship_columns(name, relationship, identity) do
    case Ash.Resource.Info.identity(relationship.destination, identity) do
      %{keys: [_key, _other | _keys] = keys} -> Map.new(keys, &{&1, "#{name}.#{&1}"})
      _single -> to_string(name)
    end
  end

  defp belongs_to(resource, key) do
    resource
    |> Ash.Resource.Info.relationships()
    |> Enum.find(&(&1.type == :belongs_to and to_string(&1.source_attribute) == to_string(key)))
  end
end
