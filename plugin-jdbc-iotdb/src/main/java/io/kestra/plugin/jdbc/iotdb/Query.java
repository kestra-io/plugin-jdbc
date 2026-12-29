package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.ZoneId;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Execute a single SQL query against Apache IoTDB",
    description = """
        Runs one SQL statement against an Apache IoTDB instance through the official JDBC driver.
        Use the JDBC URL to select the tree or table model; append `sql_dialect=table` for table-model statements.
        Supports FETCH, FETCH_ONE, STORE and NONE result modes. Default fetchSize is 10,000 rows.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Query table-model data and fetch the results",
            full = true,
            code = """
                id: iotdb_query
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.jdbc.iotdb.Query
                    url: jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table
                    username: "{{ secret('IOTDB_USERNAME') }}"
                    password: "{{ secret('IOTDB_PASSWORD') }}"
                    sql: SELECT time, device, temperature FROM readings ORDER BY time DESC LIMIT 10
                    fetchType: FETCH
                """
        ),
        @Example(
            title = "Write table-model rows with a Query task",
            full = true,
            code = """
                id: iotdb_query_write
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
                """
        )
    },
    metrics = {
        @Metric(name = "fetch.size", type = Counter.TYPE, unit = "rows", description = "The number of fetched rows."),
        @Metric(name = "duration", type = Timer.TYPE, description = "The duration of the SQL execution, including reading the result rows."),
        @Metric(name = "rows.affected", type = Counter.TYPE, unit = "rows", description = "The number of rows affected, as reported by the JDBC driver."),
        @Metric(name = "bytes", type = Counter.TYPE, unit = "bytes", description = "The size of the stored result file.")
    }
)
public class Query extends AbstractJdbcQuery implements IotdbConnectionInterface {
    @Override
    protected Object adaptParameterValue(
        RunContext runContext,
        Connection connection,
        Object value
    ) throws SQLException, IllegalVariableEvaluationException {
        return IotdbTimestampSupport.adaptParameterValue(connection, value, this.zoneId(runContext));
    }

    @Override
    protected boolean executePreparedStatement(PreparedStatement statement, String sql) throws SQLException {
        return IotdbQuerySupport.executePreparedStatement(statement, sql);
    }

    // IoTDB does not support the PreparedStatement overload with a result-set type and concurrency.
    @Override
    protected PreparedStatement createPreparedStatement(Connection conn, String sql) throws SQLException {
        return conn.prepareStatement(sql);
    }

    @Override
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new IotdbCellConverter(zoneId);
    }

    @Override
    protected Integer getFetchSize(RunContext runContext) throws IllegalVariableEvaluationException {
        return runContext.render(this.fetchSize).as(Integer.class).orElse(10000);
    }
}
