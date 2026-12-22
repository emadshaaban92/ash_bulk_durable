defmodule AshBulkDurable.Test.Parcel do
  @moduledoc """
  A resource with an input of each kind an errors sheet shows: text, numbers,
  a date, a list, and lookups by one key and by two. Test-only, on ETS.
  """
  use Ash.Resource, domain: AshBulkDurable.Test.Domain, data_layer: Ash.DataLayer.Ets

  attributes do
    uuid_primary_key :id
    attribute :code, :string, public?: true
    attribute :name, :string, public?: true
    attribute :count, :integer, public?: true
    attribute :weight, :decimal, public?: true
    attribute :sent_on, :date, public?: true
    attribute :tags, {:array, :string}, public?: true
    attribute :grade, :string, public?: true
  end

  relationships do
    belongs_to :shelf, AshBulkDurable.Test.Shelf, public?: true
    belongs_to :slot, AshBulkDurable.Test.Shelf, public?: true
  end

  identities do
    identity :code, [:code], pre_check_with: AshBulkDurable.Test.Domain
  end

  actions do
    default_accept [
      :code,
      :name,
      :count,
      :weight,
      :sent_on,
      :tags,
      :grade,
      :shelf_id,
      :slot_id
    ]

    defaults [:read, :create, :update]
  end
end
