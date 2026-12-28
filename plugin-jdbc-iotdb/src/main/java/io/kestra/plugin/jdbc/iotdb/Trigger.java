package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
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

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Wait for query results on Apache IoTDB and trigger a flow",
    description = """
        Periodically executes a SQL query against Apache IoTDB and triggers a downstream flow execution when rows are returned.
        Use afterSQL to mark delivered rows so subsequent polls do not trigger again for the same rows.
        """
)
@Plugin(
    examples = {
        @Example(
            title = "Trigger a flow when new table-model rows are found",
            full = true,
            code = """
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
                """
        )
    }
)
public class Trigger extends AbstractJdbcTrigger implements IotdbConnectionInterface {
    @Override
    protected AbstractJdbcQuery.Output runQuery(RunContext runContext) throws Exception {
        var query = Query.builder()
            .id(this.id)
            .type(Query.class.getName())
            .url(this.getUrl())
            .username(this.getUsername())
            .password(this.getPassword())
            .timeZoneId(this.getTimeZoneId())
            .sql(this.getSql())
            .afterSQL(this.getAfterSQL())
            .fetch(this.isFetch())
            .store(this.isStore())
            .fetchOne(this.isFetchOne())
            .fetchType(Property.ofValue(this.renderFetchType(runContext)))
            .skipExecutionDetails(true)
            .fetchSize(this.getFetchSize())
            .additionalVars(this.additionalVars)
            .parameters(this.getParameters())
            .build();

        return query.run(runContext);
    }
}
