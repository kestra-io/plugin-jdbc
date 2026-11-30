# How to use the Progress OpenEdge plugin

Run SQL queries and poll tables on Progress OpenEdge through the DataDirect JDBC driver. See the [Progress OpenEdge SQL documentation](https://docs.progress.com/bundle/openedge-sql-development/page/Introduction.html).

## Authentication

The plugin connects to Progress OpenEdge through the proprietary DataDirect JDBC driver.

- `url` (required): DataDirect JDBC URL in the form `jdbc:datadirect:openedge://<host>:<port>;databaseName=<database>`.
- `username` and `password`: database credentials. The password is marked as a secret property.
- `timeZoneId`: optional time zone used when converting date/time values.

Use [Kestra secrets](https://kestra.io/docs/concepts/secret) for credentials and [plugin defaults](https://kestra.io/docs/workflow-components/plugin-defaults) to configure shared connection values.

The Progress DataDirect driver is proprietary and is not bundled with this plugin or published as a dependency. Obtain it under the applicable OpenEdge license. For self-hosted Kestra, place `openedge.jar` and the companion JARs required by your DataDirect release in the same plugin directory as `plugin-jdbc-openedge-<version>.jar`. The driver must expose the standard JDBC service-provider entry for `com.ddtek.jdbc.openedge.OpenEdgeDriver`; the plugin discovers it from the plugin classloader without reflective loading or a configurable driver path. This uses the normal plugin classloader and does not require an Enterprise feature.

For example:

```text
plugins/
└── openedge/
    ├── plugin-jdbc-openedge-<version>.jar
    ├── openedge.jar
    └── pool.jar
```

Use the companion JARs required by your exact DataDirect/OpenEdge release. Do not place the vendor JARs in the top-level `plugins/` directory as separate plugins.

## Tasks

### Query

`Query` executes one SQL statement. The required properties are `url` and `sql`; `username` and `password` provide credentials when required by the database. `fetchType` controls the result mode (`FETCH_ONE`, `FETCH`, or `STORE`), and `fetchSize` and `timeZoneId` are optional.

```yaml
id: openedge_query
namespace: company.team

tasks:
  - id: extract
    type: io.kestra.plugin.jdbc.openedge.Query
    url: jdbc:datadirect:openedge://erp-db.example.com:20000;databaseName=erp
    username: "{{ secret('OPENEDGE_USERNAME') }}"
    password: "{{ secret('OPENEDGE_PASSWORD') }}"
    sql: SELECT TOP 100 * FROM PUB.customer
    fetchType: STORE
```

### Queries

`Queries` executes multiple SQL statements separated by semicolons. It accepts the same connection properties as `Query`, plus the optional `transaction` property to control transactional execution.

```yaml
id: openedge_queries
namespace: company.team

tasks:
  - id: queries
    type: io.kestra.plugin.jdbc.openedge.Queries
    url: jdbc:datadirect:openedge://erp-db.example.com:20000;databaseName=erp
    username: "{{ secret('OPENEDGE_USERNAME') }}"
    password: "{{ secret('OPENEDGE_PASSWORD') }}"
    sql: SELECT COUNT(*) FROM PUB.customer; SELECT COUNT(*) FROM PUB.orders
    fetchType: FETCH
```

To copy extracted data into PostgreSQL, use the output of an OpenEdge `Query` with the PostgreSQL `Batch` task.

## Triggers

`Trigger` polls a query at the configured interval and starts a flow when rows are returned. It accepts the same connection properties as the tasks, plus `interval`, `fetchType`, and optional `afterSQL`.

Set `afterSQL` to mark or otherwise advance the rows returned by the polling query. Without it, the same matching rows can be returned on every poll and trigger repeated executions.

```yaml
id: openedge_trigger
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
    type: io.kestra.plugin.jdbc.openedge.Trigger
    interval: PT5M
    url: jdbc:datadirect:openedge://erp-db.example.com:20000;databaseName=erp
    username: "{{ secret('OPENEDGE_USERNAME') }}"
    password: "{{ secret('OPENEDGE_PASSWORD') }}"
    sql: SELECT * FROM PUB.orders WHERE status = 'NEW'
    afterSQL: UPDATE PUB.orders SET status = 'PROCESSED' WHERE status = 'NEW'
    fetchType: FETCH
```

OpenEdge SQL supports `SELECT TOP n` for limiting rows, and tables are commonly exposed under the `PUB` schema. OpenEdge ABL `DATETIME` is exposed through SQL as `TIMESTAMP`; this plugin converts `TIME` to `LocalTime` and `TIMESTAMP`/`DATETIME` to `LocalDateTime`. Other supported values use the shared JDBC converter.
