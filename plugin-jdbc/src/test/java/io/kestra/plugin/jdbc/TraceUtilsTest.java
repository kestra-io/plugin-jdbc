package io.kestra.plugin.jdbc;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.Map;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

class TraceUtilsTest {
    private static String str(Attributes attributes, String key) {
        return attributes.get(AttributeKey.stringKey(key));
    }

    private static Connection connection(String product, String url, String catalog, String schema) {
        var metaData = (DatabaseMetaData) Proxy.newProxyInstance(
            TraceUtilsTest.class.getClassLoader(), new Class<?>[]{DatabaseMetaData.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "getDatabaseProductName" -> product;
                case "getURL" -> url;
                default -> null;
            }
        );
        return (Connection) Proxy.newProxyInstance(
            TraceUtilsTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (proxy, method, args) -> switch (method.getName()) {
                case "getMetaData" -> metaData;
                case "getCatalog" -> catalog;
                case "getSchema" -> schema;
                default -> null;
            }
        );
    }

    @Test
    void shouldSetAllAttributes() {
        var attributes = TraceUtils.from(
            connection("PostgreSQL", "jdbc:postgresql://db.example.com:5432/app", "app", "public"),
            "SELECT * FROM users WHERE id = ?", null
        );

        assertThat(str(attributes, "db.system.name"), is("postgresql"));
        assertThat(str(attributes, "db.namespace"), is("app|public"));
        assertThat(str(attributes, "server.address"), is("db.example.com"));
        assertThat(attributes.get(AttributeKey.longKey("server.port")), is(5432L));
        assertThat(str(attributes, "db.operation.name"), is("SELECT"));
        assertThat(str(attributes, "db.collection.name"), is("users"));
    }

    @Test
    void shouldNeverRecordQueryText() {
        var attributes = TraceUtils.from(
            connection("PostgreSQL", "jdbc:postgresql://localhost/app", null, null),
            "SELECT * FROM users WHERE token = 'secret'", null
        );

        assertThat(str(attributes, "db.query.text"), is(nullValue()));
    }

    @Test
    void shouldOmitCollectionForMultipleTables() {
        var attributes = TraceUtils.from(
            connection("PostgreSQL", "jdbc:postgresql://localhost/app", null, null),
            "SELECT * FROM a JOIN b ON a.id = b.id", null
        );

        assertThat(str(attributes, "db.collection.name"), is(nullValue()));
    }

    @Test
    void shouldUseCatalogOrSchemaAlone() {
        assertThat(str(TraceUtils.from(connection("MySQL", "jdbc:mysql://h/db", "db", null), "SELECT 1", null), "db.namespace"), is("db"));
        assertThat(str(TraceUtils.from(connection("MySQL", "jdbc:mysql://h/db", " ", "s"), "SELECT 1", null), "db.namespace"), is("s"));
        assertThat(str(TraceUtils.from(connection("MySQL", "jdbc:mysql://h/db", null, null), "SELECT 1", null), "db.namespace"), is(nullValue()));
    }

    @Test
    void shouldSkipServerForNonHierarchicalUrl() {
        var attributes = TraceUtils.from(connection("SQLite", "jdbc:sqlite:/tmp/test.db", null, null), "SELECT 1", null);

        assertThat(str(attributes, "db.system.name"), is("sqlite"));
        assertThat(str(attributes, "server.address"), is(nullValue()));
    }

    @Test
    void shouldBeBestEffortWithoutConnection() {
        var attributes = TraceUtils.from(null, "DELETE FROM users", null);

        assertThat(str(attributes, "db.system.name"), is(nullValue()));
        assertThat(str(attributes, "db.operation.name"), is("DELETE"));
        assertThat(str(attributes, "db.collection.name"), is("users"));
    }

    @Test
    void shouldNotFailWhenMetadataThrows() {
        var failing = (Connection) Proxy.newProxyInstance(
            TraceUtilsTest.class.getClassLoader(), new Class<?>[]{Connection.class},
            (proxy, method, args) -> {
                throw new SQLException("boom");
            }
        );

        var attributes = TraceUtils.from(failing, "SELECT 1", null);

        assertThat(str(attributes, "db.operation.name"), is("SELECT"));
    }

    @ParameterizedTest
    @CsvSource({
        "PostgreSQL,postgresql",
        "MySQL,mysql",
        "MariaDB,mariadb",
        "Microsoft SQL Server,microsoft.sql_server",
        "Oracle,oracle.db",
        "DB2/LINUXX8664,ibm.db2",
        "Snowflake,snowflake",
        "SomethingNew,somethingnew"
    })
    void shouldMapSystemName(String product, String expected) {
        assertThat(TraceUtils.systemName(product), is(expected));
    }
}
