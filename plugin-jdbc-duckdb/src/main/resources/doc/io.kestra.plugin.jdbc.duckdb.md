DuckDB tasks run SQL directly inside DuckDB. You can query in-memory data, local files provided through `inputFiles`, and files or tables exposed by DuckDB extensions and functions.

Write standard DuckDB SQL in the task `sql` property. For self-contained workflows, a common pattern is to provide small datasets with `inputFiles` and query them directly from the task.

#### Bundled Ion extension

This plugin also bundles the DuckDB `ion` extension, so Amazon Ion files can be read with `read_ion(...)` without installing anything separately.

This is useful in Kestra because some task outputs and internal data exchanges use Ion-compatible files, which can then be queried directly from DuckDB tasks.

For simple cases, schema inference works automatically:

```sql
SELECT *
FROM read_ion('sample.ion');
```

For nested or inconsistent Ion records, defining `columns := {...}` is recommended because it makes the schema explicit and avoids inference surprises:

```yaml
id: duckdb-ion
namespace: company.team

tasks:
  - id: query
    type: io.kestra.plugin.jdbc.duckdb.Query
    inputFiles:
      sample.ion: |
        {id: 1, nested: {name: "alpha"}, tags: ["x", "y"]}
        {id: 2, nested: {name: "beta"}, tags: ["z"]}
    sql: |
      SELECT id, nested.name, list_extract(tags, 1) AS first_tag
      FROM read_ion('sample.ion', columns := {
        id: 'BIGINT',
        nested: 'STRUCT(name VARCHAR)',
        tags: 'VARCHAR[]'
      })
      ORDER BY id
```

`read_ion` also supports globs and lists of files. When reading multiple files with varying schemas, `union_by_name := true` can help merge fields by name.

#### File paths

DuckDB file access is confined to the task working directory. Paths outside it, including a persistent database file at a host path such as `url: jdbc:duckdb:/data/warehouse.duckdb`, are only accessible when their directory is listed in the `allowed-paths` plugin configuration. Kestra matches plugin configurations by exact task type, so add one entry per type:

```yaml
kestra:
  plugins:
    configurations:
      - type: io.kestra.plugin.jdbc.duckdb.Query
        values:
          allowed-paths:
            - /data
      - type: io.kestra.plugin.jdbc.duckdb.Queries
        values:
          allowed-paths:
            - /data
      - type: io.kestra.plugin.jdbc.duckdb.Trigger
        values:
          allowed-paths:
            - /data
```

- Relative paths written as plain literals in file functions (`read_csv`, `read_parquet`, ...), `FROM 'file'` and `COPY` are resolved in the working directory, so `'data.csv'` reads the file provided through `inputFiles`.
- A path built dynamically (concatenation, `format()`, variables or parameters) must be absolute, for example `'{{ workingDir }}/data.csv'`.
- Write files with `COPY ... TO '{{ outputFiles.key }}'` to upload them as task outputs.
- A relative database file in `url` (for example `jdbc:duckdb:my.db`) is created in the working directory.

#### Settings and extensions

Configuration cannot be changed once the task has started. Plain `SET <name> = <literal>` and `RESET <name>` statements for harmless settings (`threads`, `memory_limit`, `TimeZone`, `s3_*`, `http_*`, `azure_*`, `hf_*`, and similar) are applied when the task starts, not at their position in the SQL, and are removed from the SQL that runs. Other configuration changes, including file-access and logging settings, are refused.

Statement-level `INSTALL` (also `FORCE INSTALL` and `INSTALL AND LOAD`) of the core extensions `httpfs`, `azure`, `aws`, `json`, `parquet` and `icu` is rewritten to `LOAD`: the plugin installs and loads these extensions when the task starts. Extensions from other repositories cannot be installed from task SQL.

Community extensions are native code that runs inside the worker with its permissions: only allow extensions you trust. The bundled `ion` extension is allowed by default. Any other extension listed in `communityExtensions` is refused unless an administrator lists it in the `allowed-community-extensions` plugin configuration. Kestra matches plugin configurations by exact task type, so add one entry per type:

```yaml
kestra:
  plugins:
    configurations:
      - type: io.kestra.plugin.jdbc.duckdb.Query
        values:
          allowed-community-extensions:
            - h3
      - type: io.kestra.plugin.jdbc.duckdb.Queries
        values:
          allowed-community-extensions:
            - h3
      - type: io.kestra.plugin.jdbc.duckdb.Trigger
        values:
          allowed-community-extensions:
            - h3
```

```yaml
id: duckdb-paths
namespace: company.team

tasks:
  - id: query
    type: io.kestra.plugin.jdbc.duckdb.Query
    inputFiles:
      data.csv: |
        id,name
        1,alpha
    outputFiles:
      - results
    sql: |
      COPY (SELECT * FROM read_csv_auto('{{ workingDir }}/data.csv'))
      TO '{{ outputFiles.results }}' (HEADER, DELIMITER ',');
```
