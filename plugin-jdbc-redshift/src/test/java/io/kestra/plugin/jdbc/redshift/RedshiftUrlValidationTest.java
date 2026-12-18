package io.kestra.plugin.jdbc.redshift;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class RedshiftUrlValidationTest {
    private static final String BASE_URL = "jdbc:redshift://127.0.0.1:5439/dev";

    @Inject
    private RunContextFactory runContextFactory;

    private void validate(String url) throws Exception {
        Query.builder().url(Property.ofValue(url)).build().connectionProperties(runContextFactory.of());
    }

    @Test
    void shouldRejectClassLoadingParams() {
        var exception = assertThrows(IllegalArgumentException.class,
            () -> validate(BASE_URL + ";ssl=true;SocketFactory=java.lang.Runtime"));
        assertTrue(exception.getMessage().contains("`SocketFactory` is not allowed for security reasons"));

        assertThrows(IllegalArgumentException.class, () -> validate("jdbc:redshift:iam://host:5439/dev?plugin_name=com.example.Evil"));
        assertThrows(IllegalArgumentException.class, () -> validate(BASE_URL + "?sslfactory=com.amazon.redshift.ssl.SingleCertValidatingFactory"));
        assertThrows(IllegalArgumentException.class, () -> validate("jdbc:redshift:iam://host:5439/dev;IniFile=/tmp/x.ini?ssl=true"));
    }

    @Test
    void shouldAllowDriverShippedValues() {
        assertDoesNotThrow(() -> validate(BASE_URL + "?ssl=true&sslfactory=com.amazon.redshift.ssl.NonValidatingFactory"));
        assertDoesNotThrow(() -> validate("jdbc:redshift:iam://host:5439/dev?plugin_name=com.amazon.redshift.plugin.OktaCredentialsProvider&idp_host=x"));
    }
}
