[
  import_deps: [:ash, :ash_postgres, :spark, :stream_data],
  inputs: ["*.{ex,exs}", "{config,lib,test}/**/*.{ex,exs}"],
  plugins: [Spark.Formatter]
]
