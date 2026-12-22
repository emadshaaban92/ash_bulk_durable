defmodule AshBulkDurable.Sheet.ErrorsSheetPropertyTest do
  @moduledoc """
  An errors sheet downloaded, edited and uploaded again changes the cells a
  user edited and nothing else, for as many rounds as the rows keep failing.

  Each case makes a bulk action of random rows, from a script's inputs, a
  selection with a shared input, or a sheet, and fails them all. Each round
  then takes its errors sheet through a real CSV file, edits random cells,
  moves or drops columns, leaves rows out, and retries with it. A plain model
  of the rows, which knows each value by the text its cell must show, says
  what every sheet shows and what every row holds after.

  The values are the awkward ones: quotes, commas, line breaks and spaces
  around a cell, numbers and dates given as terms or as text, lists, lookups
  by one key and by two, and two fields whose handler refuses cells.

  `PROPERTY_RUNS` sets how many bulk actions are generated, 100 by default.
  `mix test --seed` replays a failure.
  """
  # The field handlers are the application's.
  use ExUnit.Case, async: false
  use ExUnitProperties

  import AshBulkDurable.DataCase, only: [create_super_user: 0]

  alias AshBulkDurable.{Core, Sheet}
  alias AshBulkDurable.Core.{Reference, Runner}
  alias AshBulkDurable.Sheet.{ErrorsSheet, Field, Mapping}
  alias AshBulkDurable.Test.{Parcel, Repo, Scope, Shelf}
  alias Ecto.Adapters.SQL.Sandbox

  defmodule StrictHandler do
    @moduledoc """
    Refuses a grade that is not one of A to F, and a count that is no whole
    number, a blank one too.
    """
    use AshBulkDurable.Sheet.FieldHandler

    @impl true
    def handles?(%Field{field: %{name: name}}), do: name in [:grade, :count]

    @impl true
    def input_value(%Field{field: %{name: :grade}}, "", _context), do: :skip

    def input_value(%Field{field: %{name: name}}, raw, _context) do
      valid = if name == :grade, do: ~r/\A[A-F]\z/, else: ~r/\A-?[0-9]+\z/

      if raw =~ valid,
        do: {:ok, raw},
        else: {:error, Ash.Error.Changes.InvalidAttribute.exception(field: name, message: "bad")}
    end
  end

  @max_runs "PROPERTY_RUNS" |> System.get_env("100") |> String.to_integer()

  @fields ~w(code name count weight sent_on tags grade shelf_id slot_id)a

  # Every column a sheet may have: `slot_id` is one column, or one per key
  # once a lookup says it is looked up by two.
  @columns ~w(code name count weight sent_on tags grade shelf_id slot_id slot_id.aisle slot_id.bay)

  # The columns of the sheets bulk actions start from. Some are named like an
  # input, which they need not feed.
  @headers ~w(name grade shelf_id slot_id.bay A B C D E)

  setup do
    AshBulkDurable.StorageHelpers.put_config(:field_handlers, [StrictHandler])
  end

  @tag timeout: @max_runs * 10_000
  property "a sheet changes the cells its user edited, and nothing else" do
    check all source <- member_of([:create, :update, :selection, :sheet]),
              # Often a lookup alone, the input a selection usually shares.
              shared <- one_of([input(), map(input(), &Map.take(&1, [:shelf_id]))]),
              rows <- list_of(row(), min_length: 1, max_length: 5),
              mapping <- mapping(),
              rounds <- list_of(round(), min_length: 1, max_length: 4),
              max_runs: @max_runs do
      replay(source, rows, shared, mapping, rounds)
    end
  end

  # What the property found, each a cell its user cleared.
  describe "a cleared cell" do
    @typo %{shelf_id: {{:lookup, Shelf, :code, "typo"}, "typo"}}

    test "is cleared on a selection's row sharing no other input" do
      replay(:selection, [%{}, %{}], @typo, %{}, [
        typing([{0, "shelf_id", ""}]),
        typing([{0, "name", "b"}])
      ])
    end

    test "stays cleared once another cell is refused, whatever its first sheet had" do
      mapping = %{"code" => "A", "grade" => "B", "shelf_id" => "C"}
      cells = %{"A" => "a", "B" => "A", "C" => "typo"}

      replay(:sheet, [%{cells: cells}], %{}, mapping, [
        typing([{0, "shelf_id", ""}]),
        typing([{0, "grade", "bad"}]),
        typing([{0, "grade", "B"}])
      ])
    end

    test "stays cleared when a refused one came from the same column" do
      mapping = %{"code" => "A", "grade" => "B", "shelf_id" => "B"}

      replay(:sheet, [%{cells: %{"A" => "a", "B" => "bad"}}], %{}, mapping, [
        typing([{0, "shelf_id", ""}]),
        typing([]),
        typing([{0, "grade", "B"}])
      ])
    end

    test "stays cleared once another cell is refused, though it was refused itself" do
      replay(:update, [%{lookup: {"a", "a"}, input: %{}}], %{}, %{}, [
        typing([{0, "grade", "bad"}]),
        typing([{0, "grade", ""}]),
        typing([{0, "count", "bad"}]),
        typing([{0, "count", "7"}])
      ])
    end

    test "reads as blank when refused for it and its column is deleted" do
      mapping = %{"code" => "A", "count" => "B"}
      deleted = %{typing([]) | dropped: ["count"]}

      replay(:sheet, [%{cells: %{"A" => "a", "B" => ""}}], %{}, mapping, [
        deleted,
        typing([{0, "count", "7"}])
      ])
    end

    test "sends nothing later when another cell was refused with it" do
      replay(:update, [%{lookup: {"a", "a"}, input: @typo}], %{}, %{}, [
        typing([{0, "shelf_id", ""}, {0, "grade", "bad"}]),
        typing([{0, "grade", "B"}])
      ])
    end

    defp typing(edits), do: %{edits: edits, order: @columns, dropped: [], left_out: []}
  end

  # Takes a bulk action through `rounds`, checking each against the model.
  defp replay(source, rows, shared, mapping, rounds) do
    in_sandbox(fn scope ->
      {bulk_action, model} = submit!(source, rows, shared, mapping, scope)
      assert_held(bulk_action, model)
      Enum.reduce(rounds, model, &upload!(bulk_action, &1, &2, scope))
    end)
  end

  defp upload!(bulk_action, round, model, scope) do
    bulk_action = fail!(bulk_action)
    rows = Core.open_rows(bulk_action)

    sheet = AshBulkDurable.errors_sheet(bulk_action)
    assert_shows(sheet, rows, model)

    # A blank input has no cell; the lookup a row is found by keeps its own.
    for row <- rows do
      cells = ErrorsSheet.cells(bulk_action, row)
      refute "" in Map.values(Map.delete(cells, "code"))
    end

    assert read_back(sheet) == filled(sheet)

    edited = edit(sheet, rows, round)
    corrected = read_back(edited)
    assert {:ok, %{status: :queued}} = AshBulkDurable.retry(bulk_action, corrected, scope: scope)

    edited_model = model_after(model, edited, rows)
    assert_held(bulk_action, edited_model)
    assert_resolutions_kept(bulk_action, rows, model, edited_model)
    edited_model
  end

  # ── What is generated ───────────────────────────────────────────────────

  # A value is `{value, text}`: what an input holds, and what its cell shows.
  defp row do
    fixed_map(%{lookup: map(text(), &{&1, String.trim(&1)}), input: input(), cells: cells()})
  end

  defp input do
    optional_map(%{
      code: text_value(),
      name: one_of([text_value(), constant({nil, ""})]),
      count: map(integer(), &{&1, to_string(&1)}),
      weight: map(decimal_text(), &{Decimal.new(&1), &1}),
      sent_on: map(date(), &{&1, Date.to_iso8601(&1)}),
      tags: map(list_of(tag(), max_length: 3), &{&1, Enum.join(&1, "|")}),
      grade: map(grade(), &{&1, &1}),
      shelf_id:
        one_of([
          map(text(), &{{:lookup, Shelf, :code, &1}, String.trim(&1)}),
          map(uuid(), &{&1, &1})
        ]),
      slot_id: map({text(), one_of([text(), constant(nil)])}, &slot/1)
    })
  end

  # The cells of a row of the sheet a bulk action starts from.
  defp cells do
    cell = one_of([text(), grade(), map(integer(), &to_string/1), constant("")])
    @headers |> Map.new(&{&1, map(cell, fn cell -> String.trim(cell) end)}) |> fixed_map()
  end

  # Which column of that sheet each errors sheet column's cell came from. Two
  # may come from one.
  defp mapping do
    bind(list_of(member_of(@fields)), fn fields ->
      [:code | fields]
      |> Enum.flat_map(&sheet_columns(&1, true))
      |> Map.new(&{&1, member_of(@headers)})
      |> fixed_map()
    end)
  end

  # One upload: the cells typed over, by the row's place and the column, the
  # order the columns are saved in, those deleted, and the rows left out.
  defp round do
    fixed_map(%{
      edits: list_of(edit(), max_length: 8),
      order: shuffle(@columns),
      dropped: frequency([{3, constant([])}, {1, list_of(member_of(@columns), max_length: 3)}]),
      left_out: frequency([{3, constant([])}, {1, list_of(integer(0..4), max_length: 2)}])
    })
  end

  defp edit do
    bind(member_of(@columns), fn column ->
      tuple(
        {integer(0..4), constant(column), frequency([{5, raw(column)}, {1, constant(:same)}])}
      )
    end)
  end

  # What someone may type under `column`.
  defp raw("grade"), do: one_of([grade(), text(), constant("")])
  defp raw("count"), do: one_of([map(integer(), &to_string/1), text()])
  defp raw("tags"), do: map(list_of(text(), max_length: 3), &Enum.join(&1, "|"))
  defp raw(_column), do: one_of([text(), constant("")])

  defp text_value, do: map(text(), &{&1, String.trim(&1)})

  # Two short words make two cells agree now and then.
  defp text do
    one_of([
      member_of(["a", "b"]),
      ["a", "7", "é", "ع", " ", ",", "\"", "'", ";", "|", "=", "\t", "\n", "\r\n", "\uFEFF"]
      |> member_of()
      |> list_of(max_length: 6)
      |> map(&Enum.join/1)
    ])
  end

  # No cell can hold a tag with a `|` in it, or a blank one.
  defp tag do
    text()
    |> map(&(&1 |> String.replace("|", "") |> String.trim()))
    |> filter(&(&1 != ""), 50)
  end

  defp grade, do: member_of(~w(A B F))

  defp decimal_text,
    do: map({integer(0..999), member_of(~w(0 5 25 50))}, fn {n, f} -> "#{n}.#{f}" end)

  defp uuid, do: map(binary(length: 16), &Ecto.UUID.load!/1)

  defp slot({aisle, bay}) do
    {{:lookup, Shelf, :place, %{aisle: aisle, bay: bay}},
     %{aisle: String.trim(aisle), bay: String.trim(bay || "")}}
  end

  # ── The bulk action, and the model of it ────────────────────────────────

  # A modelled row is its own `input` (`nil` when it runs with the `shared`
  # one), the `lookup` finding its record, and `refused`, the cells its
  # handler refused, all by input name. `mapped` are the fields the source
  # sheet had, whose lookups the bulk action knows whatever its rows hold.
  defp submit!(:create, rows, _shared, _mapping, scope) do
    inputs = Enum.map(rows, &values(&1.input))
    {:ok, bulk_action} = AshBulkDurable.bulk_create(inputs, Parcel, :create, scope: scope)
    {bulk_action, model(Enum.map(rows, &model_row(&1.input)))}
  end

  defp submit!(:update, rows, _shared, _mapping, scope) do
    inputs =
      for %{lookup: {code, _text}, input: input} <- rows, do: {%{code: code}, values(input)}

    {:ok, bulk_action} =
      AshBulkDurable.update_many(inputs, Parcel, :update, identity: :code, scope: scope)

    {bulk_action, model(Enum.map(rows, &model_row(&1.input, &1.lookup)))}
  end

  defp submit!(:selection, rows, shared, _mapping, scope) do
    ids = Enum.map(rows, fn _row -> Ash.UUID.generate() end)

    {:ok, bulk_action} =
      AshBulkDurable.bulk_update(ids, :update, values(shared), resource: Parcel, scope: scope)

    {bulk_action, model(Enum.map(rows, fn _row -> model_row(nil) end), shared: shared)}
  end

  defp submit!(:sheet, rows, _shared, mapping, scope) do
    mapped = Enum.filter(@fields, &is_map_key(mapping, &1 |> sheet_columns(true) |> hd()))
    model = model([], mapped: mapped)

    model_rows =
      for %{cells: source_row} <- rows do
        cells = Map.new(mapping, fn {column, source} -> {column, source_row[source]} end)
        %{} |> model_row({cells["code"], cells["code"]}) |> read_fields(mapped, cells, model)
      end

    {:ok, bulk_action} =
      rows |> Enum.map(& &1.cells) |> Sheet.stage(sheet_mapping(mapped, mapping), scope: scope)

    {bulk_action, %{model | rows: model_rows}}
  end

  defp sheet_mapping(mapped, mapping) do
    %Mapping{
      resource: Parcel,
      action: Ash.Resource.Info.action(Parcel, :update),
      identity: Mapping.lookup_identity(Parcel, :code),
      columns:
        Map.new(mapped, fn
          :slot_id -> {:slot, %{aisle: mapping["slot_id.aisle"], bay: mapping["slot_id.bay"]}}
          :shelf_id -> {:shelf, mapping["shelf_id"]}
          field -> {field, mapping[to_string(field)]}
        end),
      rel_identities:
        for(
          {field, name, identity} <- [{:shelf_id, :shelf, :code}, {:slot_id, :slot, :place}],
          field in mapped,
          into: %{},
          do: {name, identity}
        )
    }
  end

  defp model(rows, opts \\ []),
    do: Map.merge(%{rows: rows, shared: %{}, mapped: []}, Map.new(opts))

  defp model_row(input, lookup \\ nil), do: %{input: input, lookup: lookup, refused: %{}}

  defp values(input), do: Map.new(input, fn {field, {value, _text}} -> {field, value} end)
  defp input(row, model), do: row.input || model.shared

  # Whether `field`'s cells are read as what it is looked up by.
  defp looked_up?(field, model) do
    field in model.mapped or
      Enum.any?(model.rows, &match?({{:lookup, _, _, _}, _text}, input(&1, model)[field]))
  end

  # Fails every row that ran, having resolved its references first.
  defp fail!(bulk_action) do
    for %{refused: false} = row <- Core.open_rows(bulk_action) do
      resolved =
        for {field, value} <- Runner.input(row, reload(bulk_action).input),
            Reference.reference?(value),
            into: %{},
            do: {to_string(field), "found by #{field}"}

      row
      |> Ash.Seed.update!(%{resolved_data: resolved})
      |> Ash.update!(%{error: "boom"}, action: :mark_failed, authorize?: false)
    end

    bulk_action
    |> reload()
    |> Ash.update!(%{result: :completed_with_errors}, action: :mark_finished, authorize?: false)
  end

  # ── The sheet, out and back ─────────────────────────────────────────────

  defp read_back(sheet) do
    path = Path.join(System.tmp_dir!(), "errors_#{Ash.UUID.generate()}.csv")

    try do
      File.write!(path, sheet |> Sheet.to_csv() |> Enum.to_list())
      assert {:ok, read} = AshBulkDurable.read_sheet(path)
      read
    after
      File.rm(path)
    end
  end

  defp filled(sheet) do
    blank = Map.new(sheet.headers, &{&1, ""})
    %{sheet | rows: Enum.map(sheet.rows, &Map.merge(blank, &1))}
  end

  defp edit(sheet, rows, round) do
    ids = rows |> Enum.with_index() |> Map.new(fn {row, index} -> {row.id, index} end)
    kept = Enum.filter(round.order, &(&1 in sheet.headers and &1 not in round.dropped))

    rows =
      for sheet_row <- sheet.rows, ids[sheet_row["row_id"]] not in round.left_out do
        for {index, column, typed} <- round.edits,
            index == ids[sheet_row["row_id"]],
            reduce: sheet_row do
          cells when typed == :same -> Map.put(cells, column, " #{cells[column]}\n")
          cells -> Map.put(cells, column, typed)
        end
      end

    %{sheet | headers: kept ++ ["last_error", "row_id"], rows: rows}
  end

  # ── What the model says ─────────────────────────────────────────────────

  defp columns(model), do: Enum.flat_map(@fields, &columns(&1, model))
  defp columns(field, model), do: sheet_columns(field, looked_up?(field, model))

  # The columns of one input, by whether it is `looked_up?`.
  defp sheet_columns(:slot_id, true), do: ["slot_id.aisle", "slot_id.bay"]
  defp sheet_columns(field, _looked_up?), do: [to_string(field)]

  # The cells that hold something. A record's lookup shows until an input
  # of the same name does, and a refused cell shows as it was typed.
  defp shown(row, model) do
    inputs =
      Enum.flat_map(input(row, model), fn
        {field, {_value, %{} = keys}} -> Enum.map(keys, fn {k, t} -> {"#{field}.#{k}", t} end)
        {field, {_value, text}} -> [{to_string(field), text}]
      end)

    refused = Enum.map(row.refused, fn {field, text} -> {to_string(field), text} end)

    [{"code", lookup_text(row)} | inputs ++ refused]
    |> Enum.reject(fn {_column, text} -> text == "" end)
    |> Map.new()
  end

  defp lookup_text(%{lookup: {_value, text}}), do: text
  defp lookup_text(%{lookup: nil}), do: ""

  defp model_after(model, sheet, rows) do
    sheet_rows = Map.new(sheet.rows, &{&1["row_id"], Map.take(&1, sheet.headers)})

    rows =
      for {row, %{id: id}} <- Enum.zip(model.rows, rows),
          do: row_after(row, Map.get(sheet_rows, id, %{}), model)

    %{model | rows: rows}
  end

  defp row_after(row, sheet_row, model) do
    shown = model |> columns() |> Map.new(&{&1, ""}) |> Map.merge(shown(row, model))

    cells =
      Map.new(shown, fn {column, text} ->
        {column, sheet_row |> Map.get(column, text) |> String.trim()}
      end)

    changed? = &(cells[&1] != shown[&1])

    # A refused cell is read again whatever else changes.
    read =
      Enum.filter(@fields, fn field ->
        is_map_key(row.refused, field) or field |> columns(model) |> Enum.any?(changed?)
      end)

    row = if read == [], do: row, else: read_fields(row, read, cells, model)

    # The lookup moves only if the cell showed it.
    if row.lookup && changed?.("code") && shown["code"] == lookup_text(row),
      do: %{row | lookup: {cells["code"], cells["code"]}},
      else: row
  end

  defp read_fields(row, fields, cells, model) do
    row = %{row | input: Map.drop(input(row, model), fields), refused: %{}}

    Enum.reduce(fields, row, fn field, row ->
      case read(field, looked_up?(field, model), cells) do
        {:refused, text} -> put_in(row.refused[field], text)
        :unsent -> row
        value -> put_in(row.input[field], value)
      end
    end)
  end

  defp read(:grade, _looked_up?, %{"grade" => ""}), do: :unsent
  defp read(:grade, _looked_up?, %{"grade" => t}) when t in ~w(A B C D E F), do: {t, t}
  defp read(:grade, _looked_up?, %{"grade" => text}), do: {:refused, text}

  defp read(:count, _looked_up?, %{"count" => text}) do
    case Integer.parse(text) do
      {_count, ""} -> {text, text}
      _other -> {:refused, text}
    end
  end

  defp read(:tags, _looked_up?, %{"tags" => text}) do
    tags = for tag <- String.split(text, "|"), tag = String.trim(tag), tag != "", do: tag
    {tags, Enum.join(tags, "|")}
  end

  defp read(:shelf_id, true, %{"shelf_id" => ""}), do: :unsent
  defp read(:shelf_id, true, %{"shelf_id" => text}), do: {{:lookup, Shelf, :code, text}, text}

  defp read(:slot_id, true, %{"slot_id.aisle" => aisle, "slot_id.bay" => bay}) do
    null = &if &1 == "", do: nil, else: &1

    {{:lookup, Shelf, :place, %{aisle: null.(aisle), bay: null.(bay)}}, %{aisle: aisle, bay: bay}}
  end

  defp read(field, _looked_up?, cells) do
    text = cells[to_string(field)]
    {text, text}
  end

  # ── What is checked ─────────────────────────────────────────────────────

  defp assert_shows(sheet, rows, model) do
    assert sheet.headers == ["row_id", "last_error" | Enum.sort(columns(model))]
    assert Enum.map(sheet.rows, & &1["row_id"]) == Enum.map(rows, & &1.id)

    for {sheet_row, row} <- Enum.zip(sheet.rows, model.rows) do
      cells = Map.drop(sheet_row, ["row_id", "last_error"])
      assert Map.reject(cells, fn {_column, cell} -> cell == "" end) == shown(row, model)
    end
  end

  # What every row would run with, and on which record.
  defp assert_held(bulk_action, model) do
    %{input: shared} = reload(bulk_action)

    for {row, expected} <- Enum.zip(Core.open_rows(bulk_action), model.rows) do
      assert Runner.input(row, shared) == values(input(expected, model))
      assert row.refused == (expected.refused != %{})
      assert row.status == :failed == row.refused

      with {code, _text} <- expected.lookup, do: assert(row.target.lookup == %{code: code})
    end
  end

  # What a reference found is kept while the reference is.
  defp assert_resolutions_kept(bulk_action, rows, model, edited_model) do
    [rows, Core.open_rows(bulk_action), model.rows, edited_model.rows]
    |> Enum.zip()
    |> Enum.each(fn {row, retried, before, edited} ->
      before = values(input(before, model))
      edited = values(input(edited, edited_model))

      kept =
        for {name, found} <- row.resolved_data || %{},
            field = String.to_existing_atom(name),
            Map.fetch(before, field) == Map.fetch(edited, field),
            into: %{},
            do: {name, found}

      assert (retried.resolved_data || %{}) == kept
    end)
  end

  defp reload(bulk_action), do: Ash.reload!(bulk_action, authorize?: false)

  # Each case has its own sandbox: one for them all would outlive the time a
  # test may hold a connection, were there many. And its own owner, who may
  # have one unresolved bulk action.
  defp in_sandbox(fun) do
    owner = Sandbox.start_owner!(Repo, shared: true)

    try do
      fun.(Scope.new(actor: create_super_user()))
    after
      Sandbox.stop_owner(owner)
    end
  end
end
