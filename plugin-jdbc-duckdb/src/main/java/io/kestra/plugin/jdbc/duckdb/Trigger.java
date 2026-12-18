package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import io.kestra.plugin.jdbc.AbstractJdbcTrigger;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.duckdb.DuckDBDriver;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Wait for query results on DuckDB and trigger flow",
    description = """
        Periodically polls a DuckDB database by executing a SQL query at the specified interval (default 60 seconds). \
        Triggers a downstream flow execution when the query returns one or more rows. \
        Supports parameterized queries and afterSQL for marking processed rows. Use fetchType to control result handling.

        File access is confined to the trigger working directory.

        """
        + DuckDbQueryInterface.SETTINGS_NOTE + "\n"
        + DuckDbQueryInterface.ALLOWED_PATHS_NOTE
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
                    type: io.kestra.plugin.jdbc.duckdb.Trigger
                    interval: "PT5M"
                    url: 'jdbc:duckdb:'
                    sql: "SELECT current_timestamp AS checked_at"
                    fetchType: FETCH
                """
        )
    }
)
public class Trigger extends AbstractJdbcTrigger implements DuckDbQueryInterface {

    protected Object inputFiles;
    protected Property<List<String>> outputFiles;
    protected Property<String> databaseUri;

    @Builder.Default
    protected Property<Boolean> outputDbFile = Property.ofValue(false);

    @PluginProperty(group = "advanced")
    protected Property<String> storageVersion;

    @Builder.Default
    protected Property<List<String>> communityExtensions = Property.ofValue(DEFAULT_COMMUNITY_EXTENSIONS);

    @Builder.Default
    protected Property<Boolean> captureOutputFiles = Property.ofValue(true);

    @Builder.Default
    protected Property<Integer> maxCapturedFiles = Property.ofValue(100);

    @Builder.Default
    protected Property<Long> maxCapturedBytes = Property.ofValue(100L * 1024 * 1024);

    @Override
    public Property<String> getUrl() {
        return super.getUrl() == null ? Property.ofValue("jdbc:duckdb:") : super.getUrl();
    }

    @Override
    protected AbstractJdbcQuery.Output runQuery(RunContext runContext) throws Exception {
        additionalVars.put("workingDir", runContext.workingDir().path().toAbsolutePath().toString());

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
            .databaseUri(this.getDatabaseUri())
            .outputDbFile(this.getOutputDbFile())
            .storageVersion(this.getStorageVersion())
            .inputFiles(this.getInputFiles())
            .outputFiles(this.getOutputFiles())
            .communityExtensions(this.getCommunityExtensions())
            .captureOutputFiles(this.getCaptureOutputFiles())
            .maxCapturedFiles(this.getMaxCapturedFiles())
            .maxCapturedBytes(this.getMaxCapturedBytes())
            .build();
        return query.run(runContext);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if not already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(DuckDBDriver.class::isInstance)) {
            DriverManager.registerDriver(new DuckDBDriver());
        }
    }
}
