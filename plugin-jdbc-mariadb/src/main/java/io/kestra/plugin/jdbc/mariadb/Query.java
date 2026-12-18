package io.kestra.plugin.jdbc.mariadb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import org.mariadb.jdbc.Driver;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.Properties;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Execute a single SQL query against MariaDB",
    description = """
        Runs one SQL statement and fetches results. Supports parameterized queries, transactions with afterSQL, and multiple fetch modes (FETCH, FETCH_ONE, STORE). Default fetchSize is 10,000 rows for STORE mode. LOAD DATA LOCAL INFILE is disabled, and an `allowLocalInfile` URL parameter is ignored.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Send a SQL query to a MariaDB Database and fetch a row as output.",
            full = true,
            code = """
                id: mariadb_query
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.jdbc.mariadb.Query
                    url: jdbc:mariadb://127.0.0.1:3306/
                    username: mariadb_user
                    password: "{{ secret('MARIADB_PASSWORD') }}"
                    sql: select * from mariadb_types
                    fetchType: FETCH_ONE
                """
        )
    },
    metrics = {
        @Metric(
            name = "fetch.size",
            type = Counter.TYPE,
            unit = "rows",
            description = "The number of fetched rows."
        ),
        @Metric(
            name = "duration",
            type = Timer.TYPE,
            description = "The duration of the SQL execution, including reading the result rows."
        ),
        @Metric(
            name = "rows.affected",
            type = Counter.TYPE,
            unit = "rows",
            description = "The number of rows affected, as reported by the JDBC driver."
        ),
        @Metric(
            name = "bytes",
            type = Counter.TYPE,
            unit = "bytes",
            description = "The size of the stored result file."
        )
    }
)
public class Query extends AbstractJdbcQuery implements MariaDbConnectionInterface {
    @Schema(
        title = "Deprecated: no longer supported",
        description = """
            LOAD DATA LOCAL INFILE is disabled for security reasons, so setting this property fails the task.
            Use `io.kestra.plugin.jdbc.mysql.Query` with `inputFile` or `io.kestra.plugin.jdbc.mysql.Batch` instead.
            """
    )
    @PluginProperty(dynamic = true, group = "source")
    @Deprecated
    protected String inputFile;

    @Override
    public Output run(RunContext runContext) throws Exception {
        if (inputFile != null) {
            throw new IllegalArgumentException(MariaDbUtils.INPUT_FILE_UNSUPPORTED);
        }
        return super.run(runContext);
    }

    @Override
    protected boolean backslashEscapesInLiterals() {
        return true;
    }

    @Override
    protected boolean hashLineComments() {
        return true;
    }

    @Override
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new MariaDbCellConverter(zoneId);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if not already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(Driver.class::isInstance)) {
            DriverManager.registerDriver(new Driver());
        }
    }

    @Override
    public Properties connectionProperties(RunContext runContext) throws Exception {
        return MariaDbUtils.createMariaDbProperties(super.connectionProperties(runContext), false);
    }

    @Override
    protected Integer getFetchSize(RunContext runContext) throws IllegalVariableEvaluationException {
        return runContext.render(this.fetchSize).as(Integer.class).orElse(10000);
    }
}
