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
import io.kestra.plugin.jdbc.AbstractJdbcBaseQuery;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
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
    title = "Execute a single SQL query against DuckDB",
    description = """
        Runs one SQL statement in DuckDB embedded analytical database. Supports reading from CSV, Parquet, and JSON files directly. \
        Can work with in-memory databases or persistent database files. Supports parameterized queries, transactions with afterSQL, \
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
            title = "Return a structured VARIANT value with DuckDB 2.0.",
            code = """
                id: duckdb_variant
                namespace: company.team

                tasks:
                  - id: variant
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    sql: |
                      SELECT {'id': 1, 'tags': ['a', 'b']}::VARIANT AS payload;
                    fetchType: FETCH_ONE
                """
        ),
        @Example(
            full = true,
            title = "Run a query that exports results to a file, which is automatically captured and uploaded to internal storage.",
            code = """
                id: duckdb_export
                namespace: company.team

                tasks:
                  - id: export_data
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    sql: |
                      COPY (
                        SELECT 1 AS id, 'Alice' AS name
                        UNION ALL
                        SELECT 2 AS id, 'Bob' AS name
                      ) TO '{{ workingDir }}/results.csv' (HEADER, DELIMITER ',');

                  - id: read_exported_file
                    type: io.kestra.plugin.core.log.Log
                    message: "Exported file URI: {{ outputs.export_data.outputFiles['results.csv'] }}"
                """
        ),
        @Example(
            full = true,
            title = "Query multiple CSV files from a ZIP file, include the filename in the result, and output both the final dataset in ION format and the DuckDB database file.",
            code = """
                id: query_multiple_csv_files
                namespace: company.team

                tasks:
                  - id: get_zip_file
                    type: io.kestra.plugin.core.http.Download
                    uri: https://huggingface.co/datasets/kestra/datasets/resolve/main/zip/2023-01.zip

                  - id: unzip
                    type: io.kestra.plugin.compress.ArchiveDecompress
                    algorithm: ZIP
                    from: "{{outputs.get_zip_file.uri}}"

                  - id: duckdb
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    inputFiles: "{{outputs.unzip.files}}"
                    sql: SELECT * FROM read_csv_auto('**/*-outcomes.csv', union_by_name=true, filename=true);
                    store: true  # output data in ION format
                    outputDbFile: true  # output the DuckDB database file
                """
        ),
        @Example(
            full = true,
            title = "Execute a query that reads from an existing database file using a URL.",
            code = """
                id: query_duckdb
                namespace: company.team

                inputs:
                  - id: my_db
                    type: FILE

                tasks:
                  - id: query1
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    databaseUri: "{{ inputs.my_db }}"
                    sql: SELECT * FROM table_name;
                    fetchType: STORE
                """
        ),
        @Example(
            full = true,
            title = "Read an Ion file directly with DuckDB. Kestra uses Ion as an intermediate storage format, and the bundled Ion extension lets DuckDB read it directly.",
            code = """
                id: read_ion_file
                namespace: company.team

                tasks:
                  - id: read
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    inputFiles:
                      sample.ion: |
                        {a: 1, b: "x"}
                    sql: |
                      SELECT a, b
                      FROM read_ion('sample.ion');
                    fetchType: FETCH_ONE
                """
        ),
        @Example(
            full = true,
            title = "Create a database file readable by DuckDB 1.5.6 and reuse it in a later task.",
            code = """
                id: duckdb_compatible_database
                namespace: company.team

                tasks:
                  - id: export_database
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    storageVersion: v1.5.6
                    sql: CREATE TABLE events AS SELECT 42 AS id;
                    fetchType: NONE
                    outputDbFile: true

                  - id: read_database
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    databaseUri: "{{ outputs.export_database.databaseUri }}"
                    sql: SELECT id FROM events;
                    fetchType: FETCH_ONE
                """
        ),
        @Example(
            full = true,
            title = "Query MotherDuck and export CSV (requires MotherDuck support for DuckDB 2.0)",
            code = """
                # Requires a MotherDuck release that supports this plugin's DuckDB 2.0 client.
                # Check MotherDuck's supported versions before running this example.
                id: motherduck
                namespace: company.team

                tasks:
                  - id: query
                    type: io.kestra.plugin.jdbc.duckdb.Query
                    url: jdbc:duckdb:md:my_db?motherduck_token={{ secret('MOTHERDUCK_TOKEN') }}
                    timeZoneId: Europe/Berlin
                    sql: |
                      SELECT by, COUNT(*) as nr_comments
                      FROM sample_data.hn.hacker_news
                      GROUP BY by
                      ORDER BY nr_comments DESC;
                    fetchType: STORE

                  - id: csv
                    type: io.kestra.plugin.serdes.csv.IonToCsv
                    from: "{{ outputs.query.uri }}"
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
public class Query extends AbstractJdbcQuery implements DuckDbQueryInterface {
    private static final String DEFAULT_URL = "jdbc:duckdb:";

    @Builder.Default
    @PluginProperty(group = "connection")
    private Property<String> url = Property.ofValue(DEFAULT_URL);

    @PluginProperty(group = "source")
    protected Object inputFiles;
    @PluginProperty(group = "connection")
    protected Property<String> databaseUri;

    @Schema(
        title = "Whether to store or not the database file in the internal storage",
        description = """
            New databases use the DuckDB 2.0 storage format by default, which DuckDB 1.x cannot open. \
            Set `storageVersion`, for example `v1.5.6`, when creating a file for older consumers. \
            Databases loaded via databaseUri retain their existing format and are not downgraded.
            """
    )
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
    private transient Path databaseFile;

    @Getter(AccessLevel.NONE)
    private transient Path pluginDirectory;

    @Override
    public Path pluginDirectory() {
        return this.pluginDirectory;
    }

    @Override
    public Query.Output run(RunContext runContext) throws Exception {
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

    private Query.Output runConfined(RunContext runContext) throws Exception {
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
            }
        } else if (DEFAULT_URL.equals(rUrl) && this.databaseFile != null) {
            additionalVars.put("dbFilePath", databaseFile.toAbsolutePath());
        } else {
            this.databaseFile = runContext.workingDir().createTempFile(".db");
            Files.delete(this.databaseFile);
        }

        additionalVars.put("workingDir", workingDirectory.toAbsolutePath().toString());

        // inputFiles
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

        // outputFiles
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

        String sql = runContext.render(this.sql).as(String.class, this.additionalVars).orElseThrow();

        var sandboxRoot = runContext.workingDir().path().toRealPath();
        sql = DuckDbExtensionStatements.rewrite(DuckDbPathRewriter.rewrite(sql, sandboxRoot));

        // we transform filename column to show relative paths if filename parameter is used
        if (sql.toLowerCase().matches(".*filename\\s*=\\s*(true|1).*")) {
            var escapedWorkingDir = sandboxRoot.toString().replace("\\", "\\\\").replace("/", "\\/");
            sql = "SELECT * REPLACE(regexp_replace(filename, '^" + escapedWorkingDir + "/', '') AS filename) FROM (" +
                sql.replaceAll(";\\s*$", "") + ")";
        }

        var snapshot = DuckDbQueryUtils.takeSnapshot(runContext, workingDirectory, this.captureOutputFiles);

        AbstractJdbcBaseQuery.Output run;
        // Restored below so a retry re-renders the original SQL instead of replaying this attempt's rendered value.
        var originalSql = this.sql;
        this.sql = Property.ofValue(sql);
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
            .row(run.getRow())
            .rows(run.getRows())
            .uri(run.getUri())
            .size(run.getSize())
            .outputFiles(uploaded)
            .databaseUri(dbUri);
        run.copyExecutionDetailsTo(output);
        return output.build();
    }

    @SuperBuilder
    @Getter
    public static class Output extends AbstractJdbcQuery.Output {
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
    protected AbstractCellConverter getCellConverter(ZoneId zoneId) {
        return new DuckDbCellConverter(zoneId);
    }

    @Override
    public void registerDriver() throws SQLException {
        // only register the driver if not already exist to avoid a memory leak
        if (DriverManager.drivers().noneMatch(DuckDBDriver.class::isInstance)) {
            DriverManager.registerDriver(new DuckDBDriver());
        }
    }

    @Override
    protected Integer getFetchSize(RunContext runContext) throws IllegalVariableEvaluationException {
        return runContext.render(this.fetchSize).as(Integer.class).orElse(10000);
    }

    @Override
    protected void beforeExecute(RunContext runContext, Connection connection) throws Exception {
        var rSql = runContext.render(this.sql).as(String.class, this.additionalVars).orElseThrow();
        this.sql = Property.ofValue(DuckDbConnectionSetup.configureSession(runContext, connection, this.pluginDirectory, rSql, this.communityExtensions));
    }
}
