package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class IotdbConnectionInterfaceTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldAcceptTreeAndTableModelUrls() throws Exception {
        var treeUrl = "jdbc:iotdb://127.0.0.1:6667/";
        var tableUrl = "jdbc:iotdb://127.0.0.1:6667/?sql_dialect=table";

        assertEquals(treeUrl, Query.builder().url(Property.ofValue(treeUrl)).build().validateUrl(runContextFactory.of()));
        assertEquals(tableUrl, Query.builder().url(Property.ofValue(tableUrl)).build().validateUrl(runContextFactory.of()));
    }

    @Test
    void shouldRejectUrlsForOtherDatabases() {
        var query = Query.builder()
            .url(Property.ofValue("jdbc:postgresql://127.0.0.1:5432/example"))
            .build();

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> query.validateUrl(runContextFactory.of())
        );

        assertTrue(exception.getMessage().contains("jdbc:iotdb"));
    }
}
