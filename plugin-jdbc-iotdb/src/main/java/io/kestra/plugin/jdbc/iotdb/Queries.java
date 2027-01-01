package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcQueries;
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
    title = "Execute multiple SQL statements against Apache IoTDB",
    description = """
        Runs multiple SQL statements against an Apache IoTDB instance through the official JDBC driver.
        Statements are separated by semicolons and executed one after another.
        Use the JDBC URL to select the tree or table model.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Run multiple SQL statements against Apache IoTDB",
            full = true,
            code = """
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
                """
        )
    },
    metrics = {
        @Metric(name = "fetch.size", type = Counter.TYPE, unit = "rows", description = "The number of fetched rows."),
        @Metric(name = "duration", type = Timer.TYPE, description = "The duration of SQL execution, including reading result rows."),
        @Metric(name = "rows.affected", type = Counter.TYPE, unit = "rows", description = "The number of rows affected, as reported by the JDBC driver."),
        @Metric(name = "bytes", type = Counter.TYPE, unit = "bytes", description = "The size of the stored result file.")
    }
)
public class Queries extends AbstractJdbcQueries implements IotdbConnectionInterface {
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
