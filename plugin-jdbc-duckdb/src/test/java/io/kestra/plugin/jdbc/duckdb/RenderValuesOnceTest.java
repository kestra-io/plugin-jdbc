package io.kestra.plugin.jdbc.duckdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import static io.kestra.core.models.tasks.common.FetchType.FETCH_ONE;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class RenderValuesOnceTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    enum Kind {
        QUERY, QUERIES
    }

    record Result(Map<String, Object> row, Map<String, URI> outputFiles) {
    }

    @Inject
    private RunContextFactory runContextFactory;

    @ParameterizedTest
    @EnumSource(Kind.class)
    void inlineInputFileContentIsRenderedOnce(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));

        var result = run(kind, runContext, Map.of("in.txt", "{{ data }}"), "SELECT content FROM read_text('in.txt');");

        assertThat(result.row().get("content"), is(EXPRESSION));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void jsonStringInputFileContentIsRenderedOnce(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));

        var result = run(kind, runContext, "{\"in.txt\": \"{{ data }}\"}", "SELECT content FROM read_text('in.txt');");

        assertThat(result.row().get("content"), is(EXPRESSION));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void workingDirResolvesInInputFiles(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var expected = runContext.workingDir().path().toAbsolutePath() + "/data";

        var fromMap = run(kind, runContext, Map.of("map.txt", "{{ workingDir }}/data"), "SELECT content FROM read_text('map.txt');");
        var fromString = run(kind, runContext, "{\"string.txt\": \"{{ workingDir }}/data\"}", "SELECT content FROM read_text('string.txt');");

        assertThat(fromMap.row().get("content"), is(expected));
        assertThat(fromString.row().get("content"), is(expected));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void databaseUriValueIsRenderedOnce(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));
        var databaseUri = Property.<String>ofExpression("{{ data }}");

        // the value is not a URI, so it becomes the content of a file DuckDB cannot open
        assertThrows(Exception.class, () -> {
            switch (kind) {
                case QUERY -> Query.builder()
                    .id(IdUtils.create()).type(Query.class.getName())
                    .databaseUri(databaseUri)
                    .sql(Property.ofValue("SELECT 1"))
                    .build().run(runContext);
                case QUERIES -> Queries.builder()
                    .id(IdUtils.create()).type(Queries.class.getName())
                    .databaseUri(databaseUri)
                    .sql(Property.ofValue("SELECT 1;"))
                    .build().run(runContext);
            }
        });

        try (var files = Files.list(runContext.workingDir().path())) {
            var contents = files.filter(Files::isRegularFile)
                .map(path -> {
                    try {
                        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8);
                    } catch (IOException e) {
                        throw new AssertionError(e);
                    }
                })
                .toList();
            assertThat(contents, hasItem(EXPRESSION));
        }
    }

    @Test
    void queryOutputFilePathIsNotRendered() throws Exception {
        outputFilePathIsNotRendered(Kind.QUERY);
    }

    @Test
    void queriesOutputFilePathIsNotRendered() throws Exception {
        outputFilePathIsNotRendered(Kind.QUERIES);
    }

    private void outputFilePathIsNotRendered(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));
        var outputFiles = Property.<List<String>>ofExpression("[\"{{ data }}\"]");
        var sql = Property.<String>ofExpression("COPY (SELECT 1 AS id) TO '{{ outputFiles[data] }}' (FORMAT CSV, HEADER);");

        // the file is found under its literal name, which the storage of this Kestra version refuses
        var error = assertThrows(IllegalArgumentException.class, () -> {
            switch (kind) {
                case QUERY -> Query.builder()
                    .id(IdUtils.create()).type(Query.class.getName())
                    .outputFiles(outputFiles)
                    .sql(sql)
                    .build().run(runContext);
                case QUERIES -> Queries.builder()
                    .id(IdUtils.create()).type(Queries.class.getName())
                    .outputFiles(outputFiles)
                    .sql(sql)
                    .build().run(runContext);
            }
        });
        assertThat(error.getMessage(), containsString(EXPRESSION));
    }

    private Result run(Kind kind, RunContext runContext, Object inputFiles, String sql) throws Exception {
        return switch (kind) {
            case QUERY -> {
                var output = Query.builder()
                    .id(IdUtils.create()).type(Query.class.getName())
                    .inputFiles(inputFiles)
                    .fetchType(Property.ofValue(FETCH_ONE))
                    .sql(Property.ofValue(sql))
                    .build().run(runContext);
                yield new Result(output.getRow(), output.getOutputFiles());
            }
            case QUERIES -> {
                var output = Queries.builder()
                    .id(IdUtils.create()).type(Queries.class.getName())
                    .inputFiles(inputFiles)
                    .fetchType(Property.ofValue(FETCH_ONE))
                    .sql(Property.ofValue(sql))
                    .build().run(runContext);
                yield new Result(output.getOutputs().getFirst().getRow(), output.getOutputFiles());
            }
        };
    }
}
