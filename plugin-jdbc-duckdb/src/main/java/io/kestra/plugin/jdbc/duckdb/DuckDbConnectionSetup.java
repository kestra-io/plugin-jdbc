package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import org.slf4j.Logger;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

final class DuckDbConnectionSetup {
    static final String ALLOWED_COMMUNITY_EXTENSIONS_KEY = "allowed-community-extensions";
    private static final Pattern EXTENSION_NAME = Pattern.compile("[A-Za-z0-9_]+");
    private static final String BUNDLED_EXTENSIONS_ROOT = "duckdb-community-extensions";
    private static final String BUNDLED_EXTENSIONS_METADATA = "duckdb-community-extensions.properties";
    private static final Properties BUNDLED_EXTENSION_PROPERTIES = loadBundledExtensionProperties();

    private DuckDbConnectionSetup() {
    }

    static String configureSession(
        RunContext runContext,
        Connection connection,
        Path pluginDirectory,
        String rSql,
        Property<List<String>> communityExtensions
    ) throws Exception {
        var extensions = renderExtensions(runContext, communityExtensions);
        assertExtensionsAllowed(runContext, extensions);
        for (String extension : extensions) {
            if (!EXTENSION_NAME.matcher(extension).matches()) {
                runContext.logger().warn(
                    "Skipping DuckDB community extension '{}' because the name contains unsupported characters.",
                    extension
                );
                continue;
            }

            try {
                if (!tryLoadBundledExtension(runContext, connection, pluginDirectory, extension)) {
                    // DuckDB caches installed community extensions under ~/.duckdb/extensions/<version>/<platform> by default.
                    // Deployments can override that cache location with:
                    //   SET extension_directory = '/path/to/duckdb/extensions';
                    // Installed/loaded extensions can be inspected with:
                    //   SELECT extension_name, installed, loaded, install_path FROM duckdb_extensions();
                    execute(connection, "INSTALL " + extension + " FROM community;");
                    execute(connection, "LOAD " + extension + ";");
                }
            } catch (SQLException e) {
                logExtensionWarning(runContext.logger(), extension, e);
            }
        }

        var hoisted = DuckDbSettingStatements.hoist(rSql);
        DuckDbSandbox.apply(runContext, connection, pluginDirectory, hoisted, hoisted.sql());
        return hoisted.sql();
    }

    /**
     * Community extensions are installed before the sandbox is applied, so only the bundled ones and those an
     * administrator lists in the plugin configuration may be loaded. Flows cannot change that configuration.
     */
    private static void assertExtensionsAllowed(RunContext runContext, List<String> extensions) {
        var allowed = allowedExtensions(runContext);
        var refused = extensions.stream()
            .filter(extension -> extension == null || !allowed.contains(extension.trim().toLowerCase(Locale.ROOT)))
            .toList();
        if (refused.isEmpty()) {
            return;
        }

        var names = String.join(", ", refused.stream().map(name -> "'" + name + "'").toList());
        var subject = refused.size() == 1 ? "extension " + names + " is" : "extensions " + names + " are";
        throw new IllegalArgumentException(
            "The DuckDB community " + subject + " not allowed. Community extensions are native code that runs with "
                + "the worker's permissions, so only the extensions shipped with the plugin (" + String.join(", ", bundledExtensionNames())
                + ") can be used unless an administrator lists more in the `" + ALLOWED_COMMUNITY_EXTENSIONS_KEY
                + "` plugin configuration of the task type, for example:\n"
                + "kestra:\n"
                + "  plugins:\n"
                + "    configurations:\n"
                + "      - type: io.kestra.plugin.jdbc.duckdb.Query\n"
                + "        values:\n"
                + "          " + ALLOWED_COMMUNITY_EXTENSIONS_KEY + ":\n"
                + String.join("", refused.stream().map(name -> "            - " + name + "\n").toList())
                + "Use the type io.kestra.plugin.jdbc.duckdb.Queries or io.kestra.plugin.jdbc.duckdb.Trigger for those tasks."
        );
    }

    private static Set<String> allowedExtensions(RunContext runContext) {
        var allowed = new LinkedHashSet<>(bundledExtensionNames());
        for (var entry : DuckDbSandbox.listConfiguration(runContext, ALLOWED_COMMUNITY_EXTENSIONS_KEY, "extension names")) {
            if (!entry.isBlank()) {
                allowed.add(entry.trim().toLowerCase(Locale.ROOT));
            }
        }
        return allowed;
    }

    // The default extensions are always bundled; listing them too keeps them usable when the build metadata is missing.
    private static Set<String> bundledExtensionNames() {
        var names = new LinkedHashSet<>(DuckDbQueryInterface.DEFAULT_COMMUNITY_EXTENSIONS);
        for (var name : BUNDLED_EXTENSION_PROPERTIES.getProperty("bundled.extensions", "").split(",")) {
            if (!name.isBlank()) {
                names.add(name.trim().toLowerCase(Locale.ROOT));
            }
        }
        return names;
    }

    private static List<String> renderExtensions(RunContext runContext, Property<List<String>> communityExtensions)
        throws IllegalVariableEvaluationException {
        if (communityExtensions == null) {
            return DuckDbQueryInterface.DEFAULT_COMMUNITY_EXTENSIONS;
        }

        List<String> rendered = runContext.render(communityExtensions).asList(String.class);
        return rendered == null ? List.of() : rendered;
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static boolean tryLoadBundledExtension(
        RunContext runContext,
        Connection connection,
        Path pluginDirectory,
        String extension
    ) {
        String platform = bundledPlatform();
        if (platform == null) {
            return false;
        }

        String resourcePath = bundledResourcePath(extension, platform);
        try (InputStream inputStream = DuckDbConnectionSetup.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (inputStream == null) {
                runContext.logger().debug(
                    "Bundled DuckDB extension '{}' is not available for platform '{}'; falling back to community install.",
                    extension,
                    platform
                );
                return false;
            }

            Path extractedExtension = extractBundledExtension(inputStream, pluginDirectory, extension, platform);
            execute(connection, "LOAD '" + escapeSqlLiteral(extractedExtension.toAbsolutePath().toString()) + "';");
            runContext.logger().debug(
                "Loaded DuckDB extension '{}' from bundled {} binary.",
                extension,
                platform
            );
            return true;
        } catch (IOException | SQLException e) {
            runContext.logger().warn(
                "Failed to load bundled DuckDB extension '{}'. Falling back to community install. message={}",
                extension,
                e.getMessage()
            );
            return false;
        }
    }

    private static String bundledResourcePath(String extension, String platform) {
        return BUNDLED_EXTENSIONS_ROOT + "/" + bundledDuckDbVersion() + "/" + platform + "/" + extension + ".duckdb_extension";
    }

    private static String bundledDuckDbVersion() {
        return BUNDLED_EXTENSION_PROPERTIES.getProperty("duckdb.version", "");
    }

    private static Properties loadBundledExtensionProperties() {
        Properties properties = new Properties();

        try (InputStream inputStream = DuckDbConnectionSetup.class.getClassLoader().getResourceAsStream(BUNDLED_EXTENSIONS_METADATA)) {
            if (inputStream != null) {
                properties.load(inputStream);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Unable to load DuckDB bundled extension metadata", e);
        }

        return properties;
    }

    private static Path extractBundledExtension(
        InputStream inputStream,
        Path pluginDirectory,
        String extension,
        String platform
    ) throws IOException {
        Path baseDir = pluginDirectory.resolve(".duckdb_extensions").resolve(platform);
        Files.createDirectories(baseDir);

        Path extractedExtension = baseDir.resolve(extension + ".duckdb_extension");
        Files.copy(inputStream, extractedExtension, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        return extractedExtension;
    }

    private static String bundledPlatform() {
        String osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!osName.contains("linux")) {
            return null;
        }

        String osArch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
        return switch (osArch) {
            case "amd64", "x86_64" -> "linux_amd64";
            case "aarch64", "arm64" -> "linux_arm64";
            default -> null;
        };
    }

    private static void logExtensionWarning(Logger logger, String extension, SQLException e) {
        logger.warn(
            "Failed to install/load DuckDB community extension '{}'. Continuing without it. SQLState={}, message={}",
            extension,
            e.getSQLState(),
            e.getMessage()
        );
    }

    private static String escapeSqlLiteral(String value) {
        return value.replace("'", "''");
    }
}
