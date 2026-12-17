package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.runners.RunContext;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Confines DuckDB file access to the task working directory, using DuckDB's own file-system restrictions.
 */
final class DuckDbSandbox {
    static final String ALLOWED_PATHS_KEY = "allowed-paths";

    private static final List<String> REMOTE_PREFIXES = List.of(
        "https://", "http://", "s3://", "gs://", "gcs://", "hf://", "az://", "abfss://"
    );
    private static final List<String> AZURE_SCHEMES = List.of("az://", "abfss://");
    private static final List<String> CA_BUNDLE_CANDIDATES = List.of(
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/cert.pem",
        "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
        "/etc/ssl/ca-bundle.pem"
    );
    // Startup options a flow may set in the JDBC URL; anything else could weaken the sandbox before it is applied.
    private static final Set<String> ALLOWED_URL_OPTIONS = Set.of("motherduck_token");

    private static final Pattern HTTPFS_FEATURES = Pattern.compile(
        "\\b(?:s3|http|hf|gcs|r2)_[a-z_]+|\\bcreate\\s+(?:or\\s+replace\\s+)?(?:persistent\\s+|temporary\\s+)?secret\\b",
        Pattern.CASE_INSENSITIVE
    );

    private static final List<String> FILE_REFUSALS = List.of(
        "file system operations are disabled by configuration", "Cannot access file", "Cannot access directory"
    );
    private static final List<String> SETTING_REFUSALS = List.of(
        "while database is running", "when enable_external_access is disabled", "has been disabled"
    );
    private static final String SETTINGS_HINT = "File-access settings cannot be changed in task SQL. "
        + "Ask an administrator to list the directory in the `allowed-paths` plugin configuration.";

    private static final String HINT = "Only the task working directory and the directories an administrator lists in the "
        + "`allowed-paths` plugin configuration are accessible to DuckDB. Relative paths written as plain literals in file "
        + "functions and COPY are resolved in the working directory; a path built dynamically (concatenation, format(), "
        + "variables or parameters) must be absolute, for example '{{ workingDir }}/file.csv'.";

    private DuckDbSandbox() {
    }

    static Path createPluginDirectory() throws IOException {
        return Files.createTempDirectory("kestra-duckdb-").toRealPath();
    }

    static void deleteQuietly(RunContext runContext, Path directory) {
        if (directory == null) {
            return;
        }
        try (var walk = Files.walk(directory)) {
            for (var path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        } catch (IOException | RuntimeException e) {
            runContext.logger().warn("Unable to delete the temporary DuckDB directory '{}': {}", directory, e.getMessage());
        }
    }

    static void apply(RunContext runContext, Connection connection, Path pluginDirectory, String rSql) throws Exception {
        var workingDirectory = runContext.workingDir().path().toRealPath();
        var allowed = new LinkedHashSet<String>();
        allowed.add(directoryPrefix(workingDirectory));
        allowed.add(directoryPrefix(pluginDirectory));
        adminAllowedPaths(runContext).forEach(path -> allowed.add(directoryPrefix(path)));

        prepareExtensions(runContext, connection, pluginDirectory, rSql);
        allowed.addAll(REMOTE_PREFIXES);

        var tempDirectory = Files.createDirectories(pluginDirectory.resolve("tmp"));
        execute(connection, "SET temp_directory = " + literal(tempDirectory.toString()));
        execute(connection, "SET allow_persistent_secrets = false");
        execute(connection, "SET autoinstall_known_extensions = false");
        execute(connection, "SET autoload_known_extensions = false");
        execute(connection, "SET allowed_directories = [" + String.join(", ", allowed.stream().map(DuckDbSandbox::literal).toList()) + "]");
        execute(connection, "SET enable_external_access = false");
    }

    static boolean referencesRemote(String sql) {
        if (sql == null) {
            return false;
        }
        var lower = sql.toLowerCase(Locale.ROOT);
        return REMOTE_PREFIXES.stream().anyMatch(lower::contains);
    }

    // Settings and secret types registered by httpfs only exist once it is loaded, and autoload is off after the sandbox.
    private static boolean needsHttpfs(String sql) {
        return referencesRemote(sql) || HTTPFS_FEATURES.matcher(sql).find();
    }

    private static void prepareExtensions(RunContext runContext, Connection connection, Path pluginDirectory, String sql) {
        if (sql == null) {
            return;
        }
        var lower = sql.toLowerCase(Locale.ROOT);
        var extensions = new LinkedHashSet<>(DuckDbExtensionStatements.requested(sql));
        if (needsHttpfs(sql)) {
            extensions.add("httpfs");
        }
        if (AZURE_SCHEMES.stream().anyMatch(lower::contains)) {
            extensions.add("azure");
        }

        var httpfsLoaded = false;
        for (var extension : extensions) {
            try {
                try {
                    execute(connection, "LOAD " + extension);
                } catch (SQLException notInstalled) {
                    execute(connection, "INSTALL " + extension);
                    execute(connection, "LOAD " + extension);
                }
                httpfsLoaded = httpfsLoaded || extension.equals("httpfs");
            } catch (SQLException e) {
                runContext.logger().warn("Unable to load the DuckDB '{}' extension: {}", extension, e.getMessage());
            }
        }
        if (httpfsLoaded) {
            copyCaBundle(runContext, connection, pluginDirectory);
        }
    }

    // The CA bundle is copied so that no system path has to be added to the allowed directories.
    private static void copyCaBundle(RunContext runContext, Connection connection, Path pluginDirectory) {
        for (var candidate : CA_BUNDLE_CANDIDATES) {
            var source = Path.of(candidate);
            if (!Files.isReadable(source)) {
                continue;
            }
            try {
                var copy = pluginDirectory.resolve("ca.pem");
                Files.copy(source, copy, StandardCopyOption.REPLACE_EXISTING);
                execute(connection, "SET ca_cert_file = " + literal(copy.toString()));
            } catch (IOException | SQLException e) {
                runContext.logger().warn("Unable to configure the CA bundle for DuckDB remote reads: {}", e.getMessage());
            }
            return;
        }
        runContext.logger().warn("No system CA bundle found, HTTPS reads may fail.");
    }

    static List<Path> adminAllowedPaths(RunContext runContext) {
        Optional<List<String>> configured = runContext.pluginConfiguration(ALLOWED_PATHS_KEY);
        var paths = new ArrayList<Path>();
        for (var entry : configured.orElse(List.of())) {
            try {
                var path = Path.of(entry);
                if (!path.isAbsolute()) {
                    runContext.logger().warn("Ignoring the non-absolute `{}` entry '{}'.", ALLOWED_PATHS_KEY, entry);
                    continue;
                }
                paths.add(realPath(path));
            } catch (InvalidPathException | IOException e) {
                runContext.logger().warn("Ignoring the invalid `{}` entry '{}': {}", ALLOWED_PATHS_KEY, entry, e.getMessage());
            }
        }
        return paths;
    }

    /**
     * Validates the JDBC URL before any connection or file is created.
     *
     * @return the absolute database file for a local path (relative paths resolve into the working directory), empty for in-memory and MotherDuck.
     */
    static Optional<Path> validateUrl(RunContext runContext, String url, String scheme) throws IOException {
        if (!url.startsWith(scheme)) {
            throw new IllegalArgumentException("URL scheme is invalid. URL should start with `" + scheme + "`");
        }
        var target = url.substring(scheme.length());
        var parts = target.split(";", -1);
        for (var i = 1; i < parts.length; i++) {
            var option = parts[i].trim();
            if (option.isEmpty()) {
                continue;
            }
            var key = option.contains("=") ? option.substring(0, option.indexOf('=')).trim() : option;
            if (!ALLOWED_URL_OPTIONS.contains(key.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException(
                    "The DuckDB connection option '" + key + "' is not allowed in `url`. Remove it from the URL; "
                        + "DuckDB settings must be applied with SQL statements in the query."
                );
            }
        }

        var location = parts[0];
        if (location.isEmpty() || location.startsWith(":memory:") || location.startsWith("md:") || location.startsWith("motherduck:")) {
            return Optional.empty();
        }

        // A relative database file would otherwise be created in the Kestra process directory.
        var path = Path.of(location);
        var resolved = path.isAbsolute() ? path : runContext.workingDir().path().toRealPath().resolve(path);
        assertDatabasePathAllowed(runContext, resolved);
        return Optional.of(resolved.normalize());
    }

    static void assertDatabasePathAllowed(RunContext runContext, Path path) throws IOException {
        var real = realPath(path.toAbsolutePath().normalize());
        var roots = new ArrayList<Path>();
        roots.add(runContext.workingDir().path().toRealPath());
        roots.addAll(adminAllowedPaths(runContext));
        if (roots.stream().noneMatch(real::startsWith)) {
            throw new IllegalArgumentException(
                "The DuckDB database file '" + path + "' is outside the task working directory. "
                    + "Use a path inside '{{ workingDir }}', or ask an administrator to add its directory to the `"
                    + ALLOWED_PATHS_KEY + "` plugin configuration."
            );
        }
    }

    // Resolves symlinks on the deepest existing ancestor, since the file or its directory may not exist yet.
    static Path realPath(Path path) throws IOException {
        var normalized = path.toAbsolutePath().normalize();
        var existing = normalized;
        while (existing != null && !Files.exists(existing)) {
            existing = existing.getParent();
        }
        if (existing == null) {
            return normalized;
        }
        return existing.toRealPath().resolve(existing.relativize(normalized)).normalize();
    }

    /**
     * Adds the explanation users need when DuckDB refuses a path or a frozen setting.
     */
    static Exception explain(Exception e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            var message = cause.getMessage();
            if (!(cause instanceof SQLException sqlException) || message == null) {
                continue;
            }
            if (FILE_REFUSALS.stream().anyMatch(message::contains)) {
                return new SQLException(message + "\n" + HINT, sqlException.getSQLState(), e);
            }
            if (SETTING_REFUSALS.stream().anyMatch(message::contains)) {
                return new SQLException(message + "\n" + SETTINGS_HINT, sqlException.getSQLState(), e);
            }
            if (message.contains("unsuccessful or closed pending query result")) {
                return new SQLException(message + "\nIf this query accesses files, " + HINT, sqlException.getSQLState(), e);
            }
        }
        return e;
    }

    private static String directoryPrefix(Path directory) {
        var text = directory.toString();
        return text.endsWith("/") ? text : text + "/";
    }

    private static String literal(String value) {
        return "'" + value.replace("'", "''") + "'";
    }

    private static void execute(Connection connection, String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
