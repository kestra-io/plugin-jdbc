package io.kestra.plugin.jdbc.snowflake;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import net.snowflake.client.jdbc.SnowflakeDriver;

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
    title = "Execute a single SQL query against Snowflake",
    description = "Runs one SQL statement and fetches results in Snowflake cloud data warehouse. Supports parameterized queries, transactions with afterSQL, and multiple fetch modes (FETCH, FETCH_ONE, STORE). Default fetchSize is 10,000 rows for STORE mode."
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Execute a query and fetch results in a task, and update another table with fetched results in a different task.",
            code = """
                id: snowflake_query
                namespace: company.team

                tasks:
                  - id: select
                    type: io.kestra.plugin.jdbc.snowflake.Query
                    url: jdbc:snowflake://<account_identifier>.snowflakecomputing.com
                    username: snowflake_user
                    password: "{{ secret('SNOWFLAKE_PASSWORD') }}"
                    sql: SELECT * FROM demo_db.public.customers
                    fetchType: FETCH

                  - id: generate_update
                    type: io.kestra.plugin.jdbc.snowflake.Query
                    url: jdbc:snowflake://<account_identifier>.snowflakecomputing.com
                    username: snowflake_user
                    password: "{{ secret('SNOWFLAKE_PASSWORD') }}"
                    sql: "INSERT INTO demo_db.public.customers_new (year_month, store_code, update_date) values {% for row in outputs.select.rows %} ({{ row.year_month }}, {{ row.store_code }}, TO_DATE('{{ row.date }}', 'MONTH DD, YYYY') ) {% if not loop.last %}, {% endif %} {% endfor %}"
                """
        ),
        @Example(
            full = true,
            title = "Execute a query through an authenticated HTTP proxy.",
            code = """
                id: snowflake_query_proxy
                namespace: company.team

                tasks:
                  - id: select
                    type: io.kestra.plugin.jdbc.snowflake.Query
                    url: jdbc:snowflake://<account_identifier>.snowflakecomputing.com
                    username: snowflake_user
                    password: "{{ secret('SNOWFLAKE_PASSWORD') }}"
                    proxy:
                      type: HTTP
                      address: proxy.company.com
                      port: 8080
                      username: proxy_user
                      password: "{{ secret('PROXY_PASSWORD') }}"
                    sql: SELECT * FROM demo_db.public.customers
                    fetchType: FETCH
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
public class Query extends AbstractJdbcQuery implements SnowflakeInterface {

    @PluginProperty(group = "connection", secret = true)
    private Property<String> privateKey;

    @PluginProperty(group = "connection", secret = true)
    private Property<String> privateKeyPassword;

    @PluginProperty(group = "connection")
    private Property<String> database;

    @PluginProperty(group = "advanced")
    private Property<String> warehouse;

    @PluginProperty(group = "connection")
    private Property<String> schema;

    @PluginProperty(group = "advanced")
    private Property<String> role;

    @PluginProperty(group = "advanced")
    private Property<String> queryTag;

    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    @Override
    public Properties connectionProperties(RunContext runContext) throws Exception {
        Properties properties = super.connectionProperties(runContext);

        this.renderProperties(runContext, properties);

        return properties;
    }

    @Override
    protected boolean backslashEscapesInLiterals() {
        return true;
    }

    @Override
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new SnowflakeCellConverter(zoneId);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if not already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(SnowflakeDriver.class::isInstance)) {
            DriverManager.registerDriver(new SnowflakeDriver());
        }
    }

    @Override
    protected Integer getFetchSize(RunContext runContext) throws IllegalVariableEvaluationException {
        var rFetchSize = runContext.render(this.fetchSize).as(Integer.class).orElse(10000);
        return rFetchSize;
    }
}
