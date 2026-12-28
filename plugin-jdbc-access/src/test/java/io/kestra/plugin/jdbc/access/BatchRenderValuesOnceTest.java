package io.kestra.plugin.jdbc.access;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.io.OutputStream;
import java.nio.file.Files;
import java.sql.DriverManager;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@KestraTest
class BatchRenderValuesOnceTest {
    // brackets quote an Access identifier, so this is a valid table name that also looks like an expression
    private static final String TABLE = "[{{ 7 * 7 }}]";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void tableValueIsRenderedOnce() throws Exception {
        var runContext = runContextFactory.of(Map.of("data", TABLE));
        var database = runContext.workingDir().path().resolve("batch.accdb").toString();
        TestUtils.createDatabase(database);
        var url = "jdbc:ucanaccess://" + database;
        try (var connection = DriverManager.getConnection(url); var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + TABLE + " (id INTEGER)");
        }

        var records = runContext.workingDir().createTempFile(".ion");
        try (OutputStream output = Files.newOutputStream(records)) {
            FileSerde.write(output, Map.of("id", 1));
        }

        var batch = Batch.builder()
            .url(Property.ofValue(url))
            .from(Property.ofValue(runContext.storage().putFile(records.toFile()).toString()))
            .table(Property.ofExpression("{{ data }}"))
            .columns(Property.ofValue(List.of("id")))
            .build();

        assertThat(batch.run(runContext).getRowCount(), is(1L));
    }
}
