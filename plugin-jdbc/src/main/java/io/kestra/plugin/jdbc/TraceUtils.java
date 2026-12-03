package io.kestra.plugin.jdbc;

import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Locale;
import java.util.Map;

import java.util.function.Supplier;

import io.kestra.core.models.Plugin;
import io.kestra.core.runners.RunContext;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Span;

public final class TraceUtils {
    private static final AttributeKey<String> DB_SYSTEM_NAME = AttributeKey.stringKey("db.system.name");
    private static final AttributeKey<String> DB_NAMESPACE = AttributeKey.stringKey("db.namespace");
    private static final AttributeKey<String> DB_OPERATION_NAME = AttributeKey.stringKey("db.operation.name");
    private static final AttributeKey<String> DB_COLLECTION_NAME = AttributeKey.stringKey("db.collection.name");
    private static final AttributeKey<String> SERVER_ADDRESS = AttributeKey.stringKey("server.address");
    private static final AttributeKey<Long> SERVER_PORT = AttributeKey.longKey("server.port");

    // Product name (lower-cased) fragment -> well-known `db.system.name` value.
    // Order matters: the first fragment contained in the product name wins.
    private static final Map<String, String> DB_SYSTEMS = orderedMap();

    private TraceUtils() {
    }

    /**
     * Start a span, computing the SQL semantic convention attributes only if OpenTelemetry is enabled.
     * When OpenTelemetry is disabled, the {@link OpenTelemetry} object is the no-op one,
     * so we avoid paying the cost of the metadata retrieval and the SQL analysis.
     * Don't forget to end the span.
     */
    public static Span startSpan(RunContext runContext, Class<? extends Plugin> pluginClass, String spanName, Supplier<Attributes> attributes) {
        var traces = runContext.traces();
        if (traces.getOpenTelemetry() == OpenTelemetry.noop()) {
            return traces.startSpan(pluginClass, spanName);
        }
        return traces.startSpan(pluginClass, spanName, attributes.get());
    }

    /**
     * Create common span attributes regarding OpenTelemetry semantic convention for SQL database.
     * See <a href="https://opentelemetry.io/docs/specs/semconv/db/sql/">...</a>
     * <p>
     * Everything is best-effort: a failure to read the connection metadata never fails the task, the attribute is simply omitted.
     *
     * @param connection    the open connection, used to resolve the system, namespace and server. May be null.
     * @param sql           the rendered SQL statement, used to resolve the operation and collection names.
     * @param syntax        the SQL syntax used to tokenize the statement. May be null.
     * <p>
     * The query text (`db.query.text`) is deliberately not recorded: the SQL is rendered, so it can hold secrets or input values.
     */
    public static Attributes from(Connection connection, String sql, SqlTableExtractor.Syntax syntax) {
        AttributesBuilder builder = Attributes.builder();

        var dialect = SqlTableExtractor.Dialect.ANSI;
        if (connection != null) {
            try {
                var metaData = connection.getMetaData();
                dialect = SqlTableExtractor.Dialect.of(metaData);

                var product = metaData.getDatabaseProductName();
                if (product != null && !product.isBlank()) {
                    builder.put(DB_SYSTEM_NAME, systemName(product));
                }

                putServer(builder, metaData.getURL());
            } catch (SQLException | RuntimeException ignored) {
                // best-effort
            }

            putNamespace(builder, connection);
        }

        if (sql != null && !sql.isBlank()) {
            try {
                var analysis = SqlTableExtractor.analyze(sql, dialect, syntax == null ? SqlTableExtractor.Syntax.of(dialect) : syntax);
                if (analysis.kind() != null && !"OTHER".equals(analysis.kind())) {
                    builder.put(DB_OPERATION_NAME, analysis.kind());
                }
                // db.collection.name is only set when the statement targets a single table
                var tables = analysis.tables().stream().map(SqlTableExtractor.TableReference::getName).distinct().toList();
                if (tables.size() == 1) {
                    builder.put(DB_COLLECTION_NAME, tables.getFirst());
                }
            } catch (RuntimeException | StackOverflowError ignored) {
                // best-effort
            }
        }

        return builder.build();
    }

    private static void putNamespace(AttributesBuilder builder, Connection connection) {
        String catalog = null;
        String schema = null;
        try {
            catalog = connection.getCatalog();
        } catch (SQLException | RuntimeException ignored) {
            // some drivers don't support catalogs
        }
        try {
            schema = connection.getSchema();
        } catch (SQLException | RuntimeException | AbstractMethodError ignored) {
            // some drivers don't support schemas
        }

        var hasCatalog = catalog != null && !catalog.isBlank();
        var hasSchema = schema != null && !schema.isBlank();
        // multiple components are concatenated from the most general to the most specific, separated by `|`
        if (hasCatalog && hasSchema) {
            builder.put(DB_NAMESPACE, catalog + "|" + schema);
        } else if (hasCatalog) {
            builder.put(DB_NAMESPACE, catalog);
        } else if (hasSchema) {
            builder.put(DB_NAMESPACE, schema);
        }
    }

    private static void putServer(AttributesBuilder builder, String jdbcUrl) {
        if (jdbcUrl == null) {
            return;
        }
        try {
            // jdbc:postgresql://host:5432/db -> postgresql://host:5432/db
            var url = jdbcUrl.startsWith("jdbc:") ? jdbcUrl.substring("jdbc:".length()) : jdbcUrl;
            // some drivers use `jdbc:vendor:thin:@//host:port/service`, only keep what is parseable
            var uri = URI.create(url);
            var host = uri.getHost();
            if (host != null && !host.isBlank()) {
                builder.put(SERVER_ADDRESS, host);
                if (uri.getPort() > 0) {
                    builder.put(SERVER_PORT, (long) uri.getPort());
                }
            }
        } catch (RuntimeException ignored) {
            // not a hierarchical URL (file based database, vendor specific format...)
        }
    }

    static String systemName(String productName) {
        var product = productName.toLowerCase(Locale.ROOT);
        return DB_SYSTEMS.entrySet().stream()
            .filter(e -> product.contains(e.getKey()))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(product);
    }

    private static Map<String, String> orderedMap() {
        var map = new java.util.LinkedHashMap<String, String>();
        map.put("postgres", "postgresql");
        map.put("mariadb", "mariadb");
        map.put("mysql", "mysql");
        map.put("sql server", "microsoft.sql_server");
        map.put("sqlserver", "microsoft.sql_server");
        map.put("oracle", "oracle.db");
        map.put("db2", "ibm.db2");
        map.put("sqlite", "sqlite");
        map.put("clickhouse", "clickhouse");
        map.put("snowflake", "snowflake");
        map.put("redshift", "aws.redshift");
        map.put("trino", "trino");
        map.put("hana", "sap.hana");
        map.put("sybase", "sybase");
        map.put("adaptive server", "sybase");
        map.put("vertica", "vertica");
        map.put("duckdb", "duckdb");
        map.put("dremio", "dremio");
        map.put("druid", "druid");
        map.put("pinot", "pinot");
        return map;
    }
}
