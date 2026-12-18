package io.kestra.plugin.jdbc.postgresql;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class PostgresServiceTest {
    private static final String CLEAN_URL = "jdbc:postgresql://127.0.0.1/test?ssl=true&sslmode=require";
    private static final String BLOCKED_URL = "jdbc:postgresql://127.0.0.1/test?ssl=true&SocketFactory=java.lang.Runtime";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldRejectClassLoadingParamsOnQuery() throws Exception {
        var runContext = runContextFactory.of();

        var exception = assertThrows(IllegalArgumentException.class,
            () -> Query.builder().url(Property.ofValue(BLOCKED_URL)).build().connectionProperties(runContext));
        assertTrue(exception.getMessage().contains("`SocketFactory` is not allowed for security reasons"));

        assertDoesNotThrow(() -> Query.builder().url(Property.ofValue(CLEAN_URL)).build().connectionProperties(runContext));
    }

    @Test
    void shouldRejectClassLoadingParamsOnCopyIn() throws Exception {
        var runContext = runContextFactory.of();

        assertThrows(IllegalArgumentException.class,
            () -> CopyIn.builder().url(Property.ofValue(BLOCKED_URL)).build().connectionProperties(runContext));

        assertDoesNotThrow(() -> CopyIn.builder().url(Property.ofValue(CLEAN_URL)).build().connectionProperties(runContext));
    }

    @Test
    void shouldOnlyAllowPgjdbcSslFactories() throws Exception {
        var runContext = runContextFactory.of();
        var url = "jdbc:postgresql://127.0.0.1/test?sslfactory=%s";

        assertDoesNotThrow(() -> Query.builder().url(Property.ofValue(url.formatted("org.postgresql.ssl.DefaultJavaSSLFactory"))).build().connectionProperties(runContext));

        var exception = assertThrows(IllegalArgumentException.class,
            () -> Query.builder().url(Property.ofValue(url.formatted("org.postgresql.ssl.SingleCertValidatingFactory"))).build().connectionProperties(runContext));
        assertTrue(exception.getMessage().contains("org.postgresql.ssl.DefaultJavaSSLFactory"));
    }
}
