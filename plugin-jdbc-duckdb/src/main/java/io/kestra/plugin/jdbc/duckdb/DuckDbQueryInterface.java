package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;
import io.swagger.v3.oas.annotations.media.Schema;

import java.util.List;

public interface DuckDbQueryInterface extends JdbcConnectionInterface {
    List<String> DEFAULT_COMMUNITY_EXTENSIONS = List.of("ion");

    String SETTINGS_NOTE = """
        Configuration cannot be changed once the task has started. Plain `SET <name> = <literal>` and `RESET <name>` statements \
        for harmless settings (`threads`, `memory_limit`, `TimeZone`, `s3_*`, `http_*`, `azure_*`, `hf_*`, and similar) are \
        applied when the task starts, not at their position in the SQL, and are removed from the SQL that runs. \
        Other configuration changes, including file-access and logging settings, are refused.
        """;

    String ALLOWED_PATHS_NOTE = """
        Paths outside the task working directory, including a persistent database file at a host path such as \
        `url: jdbc:duckdb:/data/warehouse.duckdb`, are only accessible when their directory is listed in the \
        `allowed-paths` plugin configuration. Kestra matches plugin configurations by exact task type, so add one entry per type:

        ```yaml
        kestra:
          plugins:
            configurations:
              - type: io.kestra.plugin.jdbc.duckdb.Query
                values:
                  allowed-paths:
                    - /data
              - type: io.kestra.plugin.jdbc.duckdb.Queries
                values:
                  allowed-paths:
                    - /data
              - type: io.kestra.plugin.jdbc.duckdb.Trigger
                values:
                  allowed-paths:
                    - /data
        ```
        """;

    String COMMUNITY_EXTENSIONS_NOTE = """
        Community extensions are native code that runs inside the worker with its permissions: only allow extensions you trust. \
        Kestra matches plugin configurations by exact task type, so add one entry per type:

        ```yaml
        kestra:
          plugins:
            configurations:
              - type: io.kestra.plugin.jdbc.duckdb.Query
                values:
                  allowed-community-extensions:
                    - h3
              - type: io.kestra.plugin.jdbc.duckdb.Queries
                values:
                  allowed-community-extensions:
                    - h3
              - type: io.kestra.plugin.jdbc.duckdb.Trigger
                values:
                  allowed-community-extensions:
                    - h3
        ```
        """;

    @Schema(
        title = "Input files to be loaded from DuckDb",
        description = """
            Describe a files map that will be written and usable by DuckDb. \
            You can reach files by their filename, example: `SELECT * FROM read_csv_auto('myfile.csv');` \
            DuckDB file access is confined to the task working directory: relative paths written as plain literals \
            in file functions (`read_csv`, `read_parquet`, ...), `FROM 'file'` and `COPY` are resolved in the working directory. \
            A path built dynamically (concatenation, `format`, variables or parameters) must be absolute, \
            for example `'{{ workingDir }}/myfile.csv'`.
            """ + ALLOWED_PATHS_NOTE
    )
    @PluginProperty(group = "source", 
        additionalProperties = String.class,
        dynamic = true
    )
    Object getInputFiles();

    @Schema(
        title = "Output file list that will be uploaded to internal storage",
        description = "List of keys that will generate temporary files.\n" +
            "On the SQL query, you can just use a variable named `outputFiles.key` for the corresponding file.\n" +
            "If you add a file with `[\"first\"]`, you can use the special vars `COPY tbl TO '{{ outputFiles.first }}' (HEADER, DELIMITER ',');`" +
            " and use this file in others tasks using `{{ outputs.taskId.outputFiles.first }}`."
    )
    @PluginProperty(group = "destination")
    Property<List<String>> getOutputFiles();

    @Schema(
        title = "Database URI",
        description = "Kestra's URI to an existing Duck DB database file"
    )
    @PluginProperty(group = "advanced")
    Property<String> getDatabaseUri();

    @Schema(
        title = "Output the database file",
        description = "This property lets you define if you want to output the in-memory database as a file for further processing."
    )
    @PluginProperty(group = "advanced")
    Property<Boolean> getOutputDbFile();

    @Schema(
        title = "DuckDB community extensions to install and load before running the SQL",
        description = """
            Defaults to `["ion"]`. Only the extensions shipped with the plugin (`ion`) and the extensions an administrator lists in the \
            `allowed-community-extensions` plugin configuration can be used; any other name fails the task before an extension is installed. \
            Each allowed extension is attempted on a best-effort basis using `INSTALL <ext> FROM community` followed by `LOAD <ext>`. \
            If installation or loading of an allowed extension fails, Kestra logs a warning and continues.
            """ + "\n" + COMMUNITY_EXTENSIONS_NOTE
    )
    @PluginProperty(group = "advanced")
    Property<List<String>> getCommunityExtensions();

    @Override
    default String getScheme() {
        return "jdbc:duckdb";
    }

    // DuckDB uses per-execution in-memory or file-scoped connections; pooling is not safe here.
    @Override
    default boolean usesConnectionPool() {
        return false;
    }
}
