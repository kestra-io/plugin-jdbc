package io.kestra.plugin.jdbc.postgresql;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PostgresServiceTest {
    @Test
    void shouldRejectClassLoadingParamsCaseInsensitively() {
        var exception = assertThrows(IllegalArgumentException.class,
            () -> PostgresService.rejectClassLoadingParams("jdbc:postgresql://127.0.0.1/test?ssl=true&SocketFactory=java.lang.Runtime"));
        assertTrue(exception.getMessage().contains("`SocketFactory` is not allowed for security reasons"));

        assertDoesNotThrow(() -> PostgresService.rejectClassLoadingParams("jdbc:postgresql://127.0.0.1/test?ssl=true&sslmode=require"));
    }
}
