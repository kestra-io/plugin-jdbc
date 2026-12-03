package io.kestra.plugin.jdbc.snowflake;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import io.kestra.plugin.jdbc.AbstractJdbcTrigger;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import net.snowflake.client.jdbc.SnowflakeDriver;

import java.sql.DriverManager;
import java.sql.SQLException;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Wait for query results on Snowflake and trigger flow",
    description = "Periodically polls a Snowflake cloud data warehouse by executing a SQL query at the specified interval (default 60 seconds). Triggers a downstream flow execution when the query returns one or more rows. Supports parameterized queries and afterSQL for marking processed rows. Use fetchType to control result handling."
)
@Plugin(
    examples = {
        @Example(
            title = "Wait for a SQL query to return results, and then iterate through rows.",
            full = true,
            code = """
                id: jdbc_trigger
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
                    type: io.kestra.plugin.jdbc.snowflake.Trigger
                    interval: "PT5M"
                    url: jdbc:snowflake://<account_identifier>.snowflakecomputing.com
                    username: "{{ secret('SNOWFLAKE_USERNAME') }}"
                    password: "{{ secret('SNOWFLAKE_PASSWORD') }}"
                    sql: "SELECT * FROM demo_db.public.customers"
                    warehouse: COMPUTE_WH
                    fetchType: FETCH
                """
        )
    }
)
public class Trigger extends AbstractJdbcTrigger implements SnowflakeInterface {

    @PluginProperty(group = "connection", secret = true)
    private Property<String> privateKey;

    @PluginProperty(group = "connection", secret = true)
    private Property<String> privateKeyPassword;

    @PluginProperty(group = "connection")
    private Property<String> database;

    @PluginProperty(group = "advanced")
    private Property<String> warehouse;

    @PluginProperty(group = "advanced")
    private Property<String> schema;

    @PluginProperty(group = "advanced")
    private Property<String> role;

    private Property<String> queryTag;

    @PluginProperty(group = "connection")
    private ProxyConfiguration proxy;

    @Override
    protected AbstractJdbcQuery.Output runQuery(RunContext runContext) throws Exception {
        var queryBuilder = Query.builder()
            .id(this.id)
            .type(Query.class.getName())
            .url(this.getUrl())
            .timeZoneId(this.getTimeZoneId())
            .sql(this.getSql())
            .afterSQL(this.getAfterSQL())
            .queryTag(this.getQueryTag())
            .fetch(this.isFetch())
            .store(this.isStore())
            .fetchOne(this.isFetchOne())
            .fetchType(Property.ofValue(this.renderFetchType(runContext)))
            .skipExecutionDetails(true)
            .fetchSize(this.getFetchSize())
            .additionalVars(this.additionalVars)
            .warehouse(this.getWarehouse())
            .database(this.getDatabase())
            .schema(this.getSchema())
            .role(this.getRole())
            .proxy(this.getProxy())
            .parameters(this.getParameters());

        if (this.getUsername() != null) {
            queryBuilder.username(this.getUsername());
        }
        if (this.getPassword() != null) {
            queryBuilder.password(this.getPassword());
        }
        if(this.getPrivateKey() != null) {
            queryBuilder.privateKey(this.getPrivateKey());
        }
        if(this.getPrivateKeyPassword() != null) {
            queryBuilder.privateKeyPassword(this.getPrivateKeyPassword());
        }
        return queryBuilder.build().run(runContext);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if not already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(SnowflakeDriver.class::isInstance)) {
            DriverManager.registerDriver(new SnowflakeDriver());
        }
    }
}
