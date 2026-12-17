DuckDB tasks run SQL directly inside DuckDB. You can query in-memory data, local files provided through `inputFiles`, and files or tables exposed by DuckDB extensions and functions.

Write standard DuckDB SQL in the task `sql` property. For self-contained workflows, a common pattern is to provide small datasets with `inputFiles` and query them directly from the task.

#### Bundled Ion extension

This plugin bundles the DuckDB `ion` extension for Linux AMD64 and ARM64, so Amazon Ion files can be read with `read_ion(...)` without a network download on these platforms.

For DuckDB 2.0, the bundled files are loaded through a local repository pinned with the matching DuckDB release's community public keys. Signature validation stays enabled. Repository definitions, bundled source files and bundled installations are kept in the task's temporary directory. Bundled installation temporarily selects a task-local extension cache, then restores DuckDB's worker cache before user SQL runs. Other allowed community extensions use the worker's default cache and can be reused across tasks. Repository changes are forbidden after the bundled installation. On other platforms, or if bundled loading fails, the plugin attempts to install Ion from the community repository and logs a warning if installation or loading fails.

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

#### Automatic output files

Files generated within DuckDB queries in the task's working directory (such as via `COPY ... TO '{{ workingDir }}/results.csv'`) are automatically captured and uploaded to Kestra's internal storage as task outputs.

To reference these output files in downstream tasks, use bracket syntax:

```yaml
{{ outputs.taskId.outputFiles['results.csv'] }}
```

Nested directory paths (e.g., `COPY ... TO '{{ workingDir }}/exports/data.csv'`) are also supported and accessible via `{{ outputs.taskId.outputFiles['exports/data.csv'] }}`.

Automatic capture is enabled by default and can be opted out of by setting `captureOutputFiles: false`.

##### Exclusions and Limits

The following files are excluded from automatic capture:
- Database files (`*.db` and `*.wal`)
- Temporary files (`*.tmp`)
- Pre-existing files that were not modified during query execution

Safety limits are enforced to prevent unintended large uploads:
- `maxCapturedFiles` (default: 100): Maximum number of new or modified files captured.
- `maxCapturedBytes` (default: 100 MB / 104,857,600 bytes): Maximum total size of captured files.

If either limit is exceeded, execution fails with an error explaining how to adjust the limits or disable auto-capture.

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
- Write files with `COPY ... TO '{{ workingDir }}/results.csv'` or `'{{ outputFiles.key }}'` so they are captured as outputs.
- A relative database file in `url` (for example `jdbc:duckdb:my.db`) is created in the working directory.

#### Settings and extensions

Configuration cannot be changed once the task has started. Plain `SET <name> = <literal>` and `RESET <name>` statements for harmless settings (`threads`, `memory_limit`, `TimeZone`, `s3_*`, `http_*`, `azure_*`, `hf_*`, `lambda_syntax`, `error_on_division_by_zero`, `enable_legacy_parser`, and similar) are applied when the task starts, not at their position in the SQL, and are removed from the SQL that runs. Other configuration changes, including file-access and logging settings, are refused.

Statement-level `INSTALL` (also `FORCE INSTALL` and `INSTALL AND LOAD`) of the core extensions `httpfs`, `azure`, `aws`, `json`, `parquet`, `icu` and `legacy_parser` is rewritten to `LOAD`: the plugin installs and loads these extensions when the task starts. Extensions from other repositories cannot be installed from task SQL.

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
    sql: |
      COPY (SELECT * FROM read_csv_auto('{{ workingDir }}/data.csv'))
      TO '{{ workingDir }}/results.csv' (HEADER, DELIMITER ',');
```

#### Upgrading to DuckDB 2.0

Review the [DuckDB migration guide](https://duckdb.org/docs/2.0/operations_manual/migration) before upgrading existing flows.

- New database files use the DuckDB 2.0 storage format by default, which DuckDB 1.x cannot open. Existing files retain their format. Check all consumers of `outputDbFile` and keep original inputs for rollback.
- Set `storageVersion: v1.5.6` before creating a new database for DuckDB 1.5.6 consumers, or `storageVersion: v1.4.5` for DuckDB 1.4.5 consumers. The property is available on Query, Queries and Trigger, supports expressions, and is applied before the connection creates the file. Omitting it keeps the DuckDB default; `latest` explicitly selects the newest supported format. Features unavailable in the selected storage format may fail when persisted.
- `storageVersion` does not downgrade an existing 2.0 file loaded via `databaseUri`. Use export/import into a newly created compatible database when conversion is required.
- Replace `x -> x + 1` with `lambda x : x + 1`. Temporarily, use `SET lambda_syntax = 'enable_single_arrow'`.
- Integer `//` and `%` by zero throw. Use `TRY(...)` or `SET error_on_division_by_zero=false` for NULL results.
- Use DuckDB secrets for S3 credentials instead of URL parameters.
- The bundled Ion installation uses a temporary task-local cache, populated from the shipped binary without a network download. The worker's extension cache is restored before user SQL. Core extensions such as `httpfs` are installed when the task starts, only when the SQL or a hoisted setting needs them, and are not autoloaded during the query.
- For parser regressions, use `INSTALL AND LOAD legacy_parser;` followed by `SET enable_legacy_parser = true;`.
- Extension repository settings such as `custom_extension_repository` and repository trust configuration cannot be changed from task SQL. Community extensions other than the bundled `ion` must be listed in the `allowed-community-extensions` plugin configuration (see "Settings and extensions").
- `VARIANT` results are now maps, lists and scalar values instead of opaque strings. `TIMESTAMPTZ_NS` values retain nanoseconds and are returned in UTC. Untyped NULL metadata changes from `INTEGER` to `"NULL"`; the values remain null.
- Trigger now honors its configured/rendered `url`; earlier versions ignored it and polled a temporary database instead.
- Review regex matching, factorial precedence, binary literals, transaction errors, duplicate-source MERGE operations, untyped NULLs, identifier case, and profiling/logging settings in the migration guide.

For a database exported to an older consumer:

```yaml
id: duckdb-compatible-export
namespace: company.team

vars:
  reader_version: v1.5.6

tasks:
  - id: create_database
    type: io.kestra.plugin.jdbc.duckdb.Query
    storageVersion: "{{ vars.reader_version }}"
    sql: CREATE TABLE events AS SELECT 42 AS id;
    fetchType: NONE
    outputDbFile: true
```

To inspect a database's compatibility target, use DuckDB metadata rather than its raw file header:

```sql
SELECT database_name, tags['storage_version'] AS storage_version
FROM duckdb_databases();
```

`storageVersion` controls file compatibility, not SQL semantics or MotherDuck support. Use `Queries` for session setup followed by SQL; `afterSQL` runs after the query.

#### MotherDuck compatibility

Check [MotherDuck's supported client versions](https://motherduck.com/docs/troubleshooting/version-lifecycle-schedules/) before upgrading a flow that uses `jdbc:duckdb:md:` or `jdbc:duckdb:motherduck:`. As of November 19, 2026, MotherDuck lists DuckDB 1.5.6 as its maximum supported engine and JDBC 1.5.6.0 as its supported Java client. DuckDB 2.0 is outside that published range. Keep MotherDuck workflows on a plugin release with a supported driver until MotherDuck announces 2.0 support. The upgrade has no authenticated MotherDuck validation. Query, Queries and Trigger log a warning before connecting to either rendered URL prefix; the warning never includes the URL or authentication token.
