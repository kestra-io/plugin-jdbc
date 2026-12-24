package io.kestra.plugin.jdbc.postgresql;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;

// Only builds the COPY statement, so this needs no running PostgreSQL.
@KestraTest
class CopyRenderValuesOnceTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void renderedSqlIsNotRenderedAgain() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var task = CopyOut.builder().id(IdUtils.create()).type(CopyOut.class.getName()).build();

        var statement = task.query(runContext, "SELECT '" + EXPRESSION + "'", "TO STDOUT");

        assertThat(statement, containsString("COPY (SELECT '" + EXPRESSION + "') TO STDOUT"));
    }

    @Test
    void tableAndColumnsAreRenderedOnce() throws Exception {
        var runContext = runContextFactory.of(Map.of("table", EXPRESSION, "column", "{{ 1 + 1 }}"));
        var task = CopyIn.builder()
            .id(IdUtils.create())
            .type(CopyIn.class.getName())
            .table(Property.ofExpression("{{ table }}"))
            .columns(Property.ofExpression("[\"{{ column }}\"]"))
            .build();

        var statement = task.query(runContext, null, "FROM STDIN");

        assertThat(statement, containsString("COPY " + EXPRESSION + " ({{ 1 + 1 }}) FROM STDIN"));
    }
}
