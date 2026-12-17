package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import org.slf4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.regex.Pattern;

final class DuckDbConnectionSetup {
    static final String ALLOWED_COMMUNITY_EXTENSIONS_KEY = "allowed-community-extensions";
    private static final Pattern EXTENSION_NAME = Pattern.compile("[A-Za-z0-9_]+");
    private static final String BUNDLED_EXTENSIONS_ROOT = "duckdb-community-extensions";
    private static final String BUNDLED_EXTENSIONS_METADATA = "duckdb-community-extensions.properties";
    private static final String BUNDLED_PUBLIC_KEYS = "duckdb-community-public-keys.pem";
    private static final String BUNDLED_REPOSITORY = "kestra_bundled";
    private static final Properties BUNDLED_EXTENSION_PROPERTIES = loadBundledExtensionProperties();

    private DuckDbConnectionSetup() {
    }

    static void warnIfMotherDuck(RunContext runContext, String url) {
        if (url.startsWith("jdbc:duckdb:md:") || url.startsWith("jdbc:duckdb:motherduck:")) {
            runContext.logger().warn(
                "MotherDuck compatibility with this plugin's DuckDB 2.0 client has not been validated. " +
                    "Confirm that your MotherDuck release supports DuckDB 2.0 before running this flow."
            );
        }
    }

    static void configureConnectionProperties(Properties properties, Path pluginDirectory) throws IOException {
        var base = pluginDirectory.resolve(".duckdb_extensions");
        // Repository definitions can only be relocated at connection startup.
        properties.putIfAbsent("extension_repository_directory", Files.createDirectories(base.resolve("repositories")).toString());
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
                    // Reuse DuckDB's worker cache for community and autoloaded extensions.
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
        Optional<List<String>> configured = runContext.pluginConfiguration(ALLOWED_COMMUNITY_EXTENSIONS_KEY);
        for (var entry : configured.orElse(List.of())) {
            if (entry != null && !entry.isBlank()) {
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

        var rendered = runContext.render(communityExtensions).asList(String.class);
        return rendered == null ? List.of() : rendered;
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static boolean tryLoadBundledExtension(
        RunContext runContext,
        Connection connection,
        Path pluginDirectory,
        String extension
    ) {
        var platform = bundledPlatform();
        if (platform == null) {
            return false;
        }

        try {
            if (!loadBundledExtension(connection, pluginDirectory, extension, platform)) {
                runContext.logger().debug(
                    "Bundled DuckDB extension '{}' is not available for platform '{}'; falling back to community install.",
                    extension,
                    platform
                );
                return false;
            }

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

    // Separate the signed bundled loader from the best-effort online fallback.
    static boolean loadBundledExtension(Connection connection, Path pluginDirectory, String extension, String platform)
        throws IOException, SQLException {
        if (!EXTENSION_NAME.matcher(extension).matches()) {
            throw new IllegalArgumentException("Invalid DuckDB extension name: " + extension);
        }
        try (var input = DuckDbConnectionSetup.class.getClassLoader().getResourceAsStream(bundledResourcePath(extension, platform))) {
            if (input == null) {
                return false;
            }
            var repository = pluginDirectory.resolve(".duckdb_extensions").resolve("bundled");
            var extensionDirectory = repository.resolve(bundledDuckDbVersion()).resolve(platform);
            Files.createDirectories(extensionDirectory);
            Files.copy(input, extensionDirectory.resolve(extension + ".duckdb_extension"), StandardCopyOption.REPLACE_EXISTING);

            var publicKeys = String.join(", ", bundledPublicKeys().stream()
                .map(key -> "'" + escapeSqlLiteral(key) + "'").toList());
            var previousCache = "";
            try (var statement = connection.createStatement();
                 var result = statement.executeQuery("SELECT current_setting('extension_directory')")) {
                result.next();
                previousCache = result.getString(1);
            }
            var bundledCache = pluginDirectory.resolve(".duckdb_extensions").resolve("installed");
            // Keep task-specific repository origins out of the shared worker cache.
            execute(connection, "SET allow_extension_repositories = 'allowed';");
            try {
                execute(connection, "SET extension_directory = '" + escapeSqlLiteral(bundledCache.toAbsolutePath().toString()) + "';");
                execute(connection, "CREATE OR REPLACE EXTENSION REPOSITORY " + BUNDLED_REPOSITORY +
                    " WITH PREFIX '" + escapeSqlLiteral(repository.toAbsolutePath().toString()) +
                    "' USING PUBLIC KEYS " + publicKeys + ";");
                execute(connection, "INSTALL AND LOAD " + extension + " FROM " + BUNDLED_REPOSITORY + ";");
            } finally {
                try {
                    execute(connection, "SET extension_directory = '" + escapeSqlLiteral(previousCache) + "';");
                } finally {
                    execute(connection, "SET allow_extension_repositories = 'forbidden';");
                }
            }
            return true;
        }
    }

    static List<String> bundledPublicKeys() throws IOException {
        try (var input = DuckDbConnectionSetup.class.getClassLoader().getResourceAsStream(BUNDLED_PUBLIC_KEYS)) {
            if (input == null) {
                throw new IOException("Missing bundled DuckDB community public keys");
            }
            var pem = new String(input.readAllBytes(), StandardCharsets.UTF_8);
            var matcher = Pattern.compile("-----BEGIN PUBLIC KEY-----.*?-----END PUBLIC KEY-----", Pattern.DOTALL).matcher(pem);
            var keys = new ArrayList<String>();
            while (matcher.find()) {
                keys.add(matcher.group());
            }
            if (keys.isEmpty()) {
                throw new IOException("No bundled DuckDB community public keys found");
            }
            if (!Integer.toString(keys.size()).equals(BUNDLED_EXTENSION_PROPERTIES.getProperty("community.keys.count"))) {
                throw new IOException("Bundled DuckDB community public key count does not match metadata");
            }
            return keys;
        }
    }

    static String bundledResourcePath(String extension, String platform) {
        return BUNDLED_EXTENSIONS_ROOT + "/" + bundledDuckDbVersion() + "/" + platform + "/" + extension + ".duckdb_extension";
    }

    static String bundledDuckDbVersion() {
        return BUNDLED_EXTENSION_PROPERTIES.getProperty("duckdb.version", "");
    }

    private static Properties loadBundledExtensionProperties() {
        var properties = new Properties();

        try (var inputStream = DuckDbConnectionSetup.class.getClassLoader().getResourceAsStream(BUNDLED_EXTENSIONS_METADATA)) {
            if (inputStream != null) {
                properties.load(inputStream);
            }
        } catch (IOException e) {
            throw new IllegalStateException("Unable to load DuckDB bundled extension metadata", e);
        }

        return properties;
    }

    static String bundledPlatform() {
        var osName = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (!osName.contains("linux")) {
            return null;
        }

        var osArch = System.getProperty("os.arch", "").toLowerCase(Locale.ROOT);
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
