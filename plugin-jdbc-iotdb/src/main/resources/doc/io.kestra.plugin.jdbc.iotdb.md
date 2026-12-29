# How to use the Apache IoTDB plugin

Run SQL against Apache IoTDB through the official IoTDB JDBC driver. See the [Apache IoTDB documentation](https://iotdb.apache.org/) for the SQL syntax of each model.

## Connection

- `url` (required): IoTDB JDBC URL. The URL selects the SQL dialect and can select a database.
  - Tree model: `jdbc:iotdb://<host>:<rpc-port>/`
  - Table model: `jdbc:iotdb://<host>:<rpc-port>/?sql_dialect=table`
  - Table model with a database: `jdbc:iotdb://<host>:<rpc-port>/<database>?sql_dialect=table`
- `username` and `password`: IoTDB credentials. The password is marked as a secret property.
- `timeZoneId`: optional time zone used when converting timestamp values.

The default IoTDB JDBC dialect is the tree model. Set `sql_dialect=table` in the URL for table-model statements. The default IoTDB RPC port is `6667`.

Timestamp parameter values are converted to the connected IoTDB server's configured `timestamp_precision` (`ms`, `us`, or `ns`).

Use [Kestra secrets](https://kestra.io/docs/concepts/secret) for credentials and [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults) to share connection values across tasks.

The official IoTDB JDBC driver is bundled with the plugin.

## Tasks

### Query

`Query` executes one SQL statement. The required properties are `url` and `sql`; `username` and `password` provide credentials. `fetchType` controls the result mode: `FETCH`, `FETCH_ONE`, `STORE`, or `NONE`. Use `NONE` for DDL and DML statements that do not return rows.

```yaml
id: iotdb_query
namespace: company.team

tasks:
  - id: extract
    type: io.kestra.plugin.jdbc.iotdb.Query
    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: SELECT time, device, temperature FROM readings ORDER BY time DESC LIMIT 100
    fetchType: FETCH
```

DDL and DML statements run through the same task:

```yaml
id: iotdb_write
namespace: company.team

tasks:
  - id: insert
    type: io.kestra.plugin.jdbc.iotdb.Query
    url: jdbc:iotdb://127.0.0.1:6667/iotdb?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: |
      INSERT INTO readings (time, device, temperature, note) VALUES
        ('2026-01-02 00:00:00', 'dev-1', 21.5, 'first')
    fetchType: NONE
```

### Queries

`Queries` executes multiple SQL statements separated by semicolons. It accepts the same connection properties as `Query`.

```yaml
id: iotdb_queries
namespace: company.team

tasks:
  - id: queries
    type: io.kestra.plugin.jdbc.iotdb.Queries
    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: |
      SELECT device, temperature FROM readings WHERE device = 'dev-1';
      SELECT count(*) AS total FROM readings
    fetchType: FETCH
```

### Batch

`Batch` reads ION-formatted rows from Kestra internal storage and inserts them with a prepared INSERT in JDBC batches. Use the `from` property for the input file, a parameterized INSERT statement, and `columns` ordered like the `?` placeholders. ION timestamp values are converted to the server's configured timestamp precision. Data is sent in chunks of 1,000 rows by default; set `chunk` to change the batch size. The target table must exist before the task runs.

```yaml
id: iotdb_batch
namespace: company.team

tasks:
  - id: extract
    type: io.kestra.plugin.jdbc.iotdb.Query
    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: SELECT time, device, temperature, note FROM readings
    fetchType: STORE

  - id: insert
    type: io.kestra.plugin.jdbc.iotdb.Batch
    from: "{{ outputs.extract.uri }}"
    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: INSERT INTO readings_archive (time, device, temperature, note) VALUES (?, ?, ?, ?)
    columns: [time, device, temperature, note]
    chunk: 1000
```

## Triggers

`Trigger` polls a query at the configured interval and starts a flow when rows are returned. It accepts the same connection properties as `Query`, plus `interval`, `fetchType`, and optional `afterSQL`.

Set `afterSQL` to mark or otherwise advance the rows returned by the polling query. Without it, the same matching rows are returned on every poll and can trigger repeated executions.

```yaml
id: iotdb_trigger
namespace: company.team

tasks:
  - id: each
    type: io.kestra.plugin.core.flow.Loop
    values: "{{ trigger.rows }}"
    tasks:
      - id: log_row
        type: io.kestra.plugin.core.log.Log
        message: "{{ fromJson(item.value) }}"

triggers:
  - id: watch
    type: io.kestra.plugin.jdbc.iotdb.Trigger
    interval: PT5M
    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
    username: "{{ secret('IOTDB_USERNAME') }}"
    password: "{{ secret('IOTDB_PASSWORD') }}"
    sql: SELECT time, device, temperature FROM readings WHERE status = 'NEW'
    afterSQL: UPDATE readings SET status = 'PROCESSED' WHERE status = 'NEW'
    fetchType: FETCH
```
