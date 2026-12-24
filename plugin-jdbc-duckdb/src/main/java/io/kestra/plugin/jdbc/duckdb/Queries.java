package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Metric;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.executions.metrics.Timer;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.runners.PluginUtilsService;
import io.kestra.core.runners.RunContext;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.jdbc.AbstractCellConverter;
import io.kestra.plugin.jdbc.AbstractJdbcQueries;
import io.micronaut.http.uri.UriBuilder;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;
import org.duckdb.DuckDBDriver;

import java.io.File;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Schema(
    title = "Execute multiple SQL statements against DuckDB",
    description = """
        Runs multiple SQL statements in DuckDB embedded analytical database. Supports reading from CSV, Parquet, and JSON files directly. \
        Can work with in-memory databases or persistent database files. Supports parameterized queries, transactions (default enabled), \
        and all fetch modes. Can output the database file to internal storage. \
        File access is confined to the task working directory: relative paths in file functions and `COPY` resolve to the working directory, \
        dynamically built paths must be absolute (for example `'{{ workingDir }}/file.csv'`), and an administrator can allow extra directories.

        """
        + DuckDbQueryInterface.SETTINGS_NOTE + "\n"
        + DuckDbQueryInterface.ALLOWED_PATHS_NOTE
)
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Execute queries that export results to a file, which is automatically captured as an output file.",
            code = """
                id: queries_export
                namespace: company.team

                tasks:
                  - id: queries
                    type: io.kestra.plugin.jdbc.duckdb.Queries
                    sql: |-
                      CREATE TABLE users (id INT, name VARCHAR);
                      INSERT INTO users VALUES (1, 'John'), (2, 'Jane');
                      COPY users TO '{{ workingDir }}/users_export.csv' (HEADER, DELIMITER ',');
                """
        ),
        @Example(
            title = "Execute multiple queries that reads a csv, and outputs a select and a count.",
            full = true,
            code = """
                id: queries_duckdb
                namespace: company.team

                tasks:
                  - id: http_download
                    type: io.kestra.plugin.core.http.Download
                    uri: "https://huggingface.co/datasets/kestra/datasets/raw/main/csv/orders.csv"

                  - id: queries
                    type: io.kestra.plugin.jdbc.duckdb.Queries
                    url: 'jdbc:duckdb:'
                    timeZoneId: Europe/Paris
                    sql: |-
                      CREATE TABLE new_tbl AS SELECT * FROM read_csv_auto('in.csv', header=True);
                      SELECT count(customer_name) FROM new_tbl;
                      SELECT customer_name FROM new_tbl;
                    inputFiles:
                      in.csv: "{{ outputs.http_download.uri }}"
                """
        ),
        @Example(
            full = true,
            title = "Execute a query that reads a CSV file, and outputs another CSV file.",
            code = """
                id: query_duckdb
                namespace: company.team

                tasks:
                  - id: http_download
                    type: io.kestra.plugin.core.http.Download
                    uri: "https://huggingface.co/datasets/kestra/datasets/raw/main/csv/orders.csv"

                  - id: query
                    type: io.kestra.plugin.jdbc.duckdb.Queries
                    url: 'jdbc:duckdb:'
                    timeZoneId: Europe/Paris
                    sql: |-
                      CREATE TABLE new_tbl AS SELECT * FROM read_csv_auto('data.csv', header=True);

                      COPY (SELECT order_id, customer_name FROM new_tbl) TO '{{ outputFiles.out }}' (HEADER, DELIMITER ',');
                    inputFiles:
                      data.csv: "{{ outputs.http_download.uri }}"
                    outputFiles:
                       - out
                """
        ),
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
public class Queries extends AbstractJdbcQueries implements DuckDbQueryInterface {
    private static final String DEFAULT_URL = "jdbc:duckdb:";

    @PluginProperty(group = "source")
    protected Object inputFiles;

    @PluginProperty(group = "connection")
    protected Property<String> databaseUri;

    @Builder.Default
    @PluginProperty(group = "source")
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

    @Getter(AccessLevel.NONE)
    private transient Path databaseFile;

    @Builder.Default
    @PluginProperty(group = "connection")
    private Property<String> url = Property.ofValue(DEFAULT_URL);

    @Override
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new DuckDbCellConverter(zoneId);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if it doesn't already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(DuckDBDriver.class::isInstance)) {
            DriverManager.registerDriver(new DuckDBDriver());
        }
    }

    @Override
    protected Integer getFetchSize(RunContext runContext) throws IllegalVariableEvaluationException {
        return runContext.render(this.fetchSize).as(Integer.class).orElse(10000);
    }

    @Override
    @Schema(
        title = "The JDBC URL to connect to the database",
        description = """
            The default value, `jdbc:duckdb:`, will use a local in-memory database.
            Set this property when connecting to a persisted database instance, for example `jdbc:duckdb:md:my_database?motherduck_token=<my_token>` to connect to [MotherDuck](https://motherduck.com/).
            A database file path must be inside the task working directory (a relative path is created there), or inside a directory listed in the `allowed-paths` plugin configuration (see the task description for the configuration). \
            Connection options such as `;allow_unsigned_extensions=true` are not accepted.
            """,
        defaultValue = DEFAULT_URL
    )
    @NotNull
    public Property<String> getUrl() {
        if (DEFAULT_URL.equals(this.url.toString())) {
            return Property.ofValue(DEFAULT_URL + this.databaseFile);
        }
        return this.url;
    }

    @Getter(AccessLevel.NONE)
    private transient Path pluginDirectory;

    @Override
    public Path pluginDirectory() {
        return this.pluginDirectory;
    }

    @Override
    public Output run(RunContext runContext) throws Exception {
        this.pluginDirectory = DuckDbSandbox.createPluginDirectory();
        try {
            return runConfined(runContext);
        } catch (Exception e) {
            throw DuckDbSandbox.explain(e);
        } finally {
            DuckDbSandbox.deleteQuietly(runContext, this.pluginDirectory);
            this.pluginDirectory = null;
        }
    }

    private Output runConfined(RunContext runContext) throws Exception {
        var workingDirectory = runContext.workingDir().path();

        Map<String, String> outputFiles = null;

        var rUrl = runContext.render(this.url).as(String.class).orElseThrow();
        DuckDbConnectionSetup.warnIfMotherDuck(runContext, rUrl);
        var databasePath = DuckDbSandbox.validateUrl(runContext, rUrl, DEFAULT_URL);
        if (!DEFAULT_URL.equals(rUrl) && this.databaseFile == null) {
            if (databasePath.isPresent()) {
                var path = databasePath.get();

                if (!Files.exists(path.getParent())) {
                    Files.createDirectory(path.getParent());
                }

                this.databaseFile = path;

                additionalVars.put("dbFilePath", this.databaseFile.toAbsolutePath());

                URI url = URI.create(databaseFile.toAbsolutePath().toString());

                UriBuilder builder = UriBuilder.of(url);

                builder.scheme("jdbc:duckdb");

                this.url = Property.ofValue(builder.build().toString());
            } else {
                // The URL is not echoed: a MotherDuck URL can carry a token.
                throw new IllegalArgumentException("This database URL is not supported by Queries. Use `jdbc:duckdb:` (temporary database) or a local "
                        + "database file path such as `jdbc:duckdb:my.db`; in-memory and MotherDuck URLs are not supported here.");
            }
        } else if (DEFAULT_URL.equals(rUrl) && this.databaseFile != null) {
            additionalVars.put("dbFilePath", databaseFile.toAbsolutePath());
        } else {
            this.databaseFile = runContext.workingDir().createTempFile(".db");
            Files.delete(this.databaseFile);
        }

        additionalVars.put("workingDir", workingDirectory.toAbsolutePath().toString());

        Map<String, String> finalInputFiles = null;
        if (this.inputFiles != null) {
            finalInputFiles = PluginUtilsService.transformInputFiles(runContext, additionalVars, this.inputFiles);

            // Raw: names and contents are rendered above, rendering again would evaluate expressions held by their values
            PluginUtilsService.createInputFilesRaw(
                runContext,
                workingDirectory,
                finalInputFiles
            );
        }

        // Read database from URI and put it into workingDir
        if (this.databaseUri != null) {
            String dbName = IdUtils.create();
            PluginUtilsService.createInputFilesRaw(
                runContext,
                workingDirectory,
                Map.of(dbName, runContext.render(this.databaseUri).as(String.class).orElseThrow())
            );
            this.databaseFile = Path.of(workingDirectory + "/" + dbName);
            this.url = Property.ofValue(DEFAULT_URL + this.databaseFile.toAbsolutePath());
        }

        var rOutputFiles = this.outputFiles == null
            ? List.<String>of()
            : runContext.render(this.outputFiles).asList(String.class);
        if (!rOutputFiles.isEmpty()) {
            outputFiles = PluginUtilsService.createOutputFiles(
                workingDirectory,
                rOutputFiles,
                additionalVars
            );
        }

        var rSql = runContext.render(this.sql).as(String.class, this.additionalVars).orElseThrow();
        rSql = DuckDbExtensionStatements.rewrite(DuckDbPathRewriter.rewrite(rSql, runContext.workingDir().path().toRealPath()));

        var snapshot = DuckDbQueryUtils.takeSnapshot(runContext, workingDirectory, this.captureOutputFiles);

        AbstractJdbcQueries.MultiQueryOutput run;
        // Pass the already-rendered SQL on so the guard checks exactly what DuckDB executes; restored below so a retry re-renders.
        var originalSql = this.sql;
        this.sql = Property.ofValue(rSql);
        this.maskingTemplate = originalSql;
        try {
            run = super.run(runContext);
        } finally {
            this.sql = originalSql;
            this.maskingTemplate = null;
        }

        // upload output files
        var uploaded = DuckDbQueryUtils.uploadOutputFiles(
            runContext,
            workingDirectory,
            this.databaseFile,
            outputFiles,
            snapshot,
            this.maxCapturedFiles,
            this.maxCapturedBytes
        );

        // Create and output DB URI
        URI dbUri = null;
        if (runContext.render(this.getOutputDbFile()).as(Boolean.class).orElseThrow()) {
            dbUri = runContext.storage().putFile(new File(this.databaseFile.toUri()));
        }

        var output = Output.builder()
            .outputs(run.getOutputs())
            .affectedRows(run.getAffectedRows())
            .outputFiles(uploaded)
            .databaseUri(dbUri);
        run.copyExecutionDetailsTo(output);
        return output.build();
    }

    @SuperBuilder
    @Getter
    public static class Output extends AbstractJdbcQueries.MultiQueryOutput {
        @Schema(
            title = "The output files' URI in Kestra's internal storage"
        )
        @PluginProperty(additionalProperties = URI.class)
        private final Map<String, URI> outputFiles;

        @Schema(
            title = "The database output URI in Kestra's internal storage"
        )
        @PluginProperty
        private final URI databaseUri;
    }

    @Override
    protected void beforeExecute(RunContext runContext, Connection connection) throws Exception {
        var rSql = runContext.render(this.sql).as(String.class, this.additionalVars).orElseThrow();
        this.sql = Property.ofValue(DuckDbConnectionSetup.configureSession(runContext, connection, this.pluginDirectory, rSql, this.communityExtensions));
    }
}
