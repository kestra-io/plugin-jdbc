package io.kestra.plugin.jdbc.access;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasItem;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class RenderValuesOnceTest {
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    enum Kind {
        QUERY, QUERIES
    }

    @Inject
    private RunContextFactory runContextFactory;

    @ParameterizedTest
    @EnumSource(Kind.class)
    void accessFileValueIsRenderedOnce(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));

        try {
            run(kind, runContext, Property.ofExpression("{{ data }}"), null);
        } catch (Exception e) {
            // the value is not a URI, so it becomes the content of a file that may not open as a database
        }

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

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = "QUERIES")
    void outputFilePathIsNotRendered(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of("data", EXPRESSION));

        var database = runContext.workingDir().path().resolve("output.accdb").toString();
        TestUtils.createDatabase(database);

        // the file is found under its literal name, which the storage of this Kestra version refuses
        var error = assertThrows(IllegalArgumentException.class, () -> run(kind, runContext, null, Property.ofExpression("[\"{{ data }}\"]")));
        assertThat(error.getMessage(), containsString(EXPRESSION));
    }

    private Map<String, ?> run(Kind kind, RunContext runContext, Property<String> accessFile, Property<List<String>> outputFiles) throws Exception {
        var url = Property.ofValue(accessFile == null
            ? "jdbc:ucanaccess://" + runContext.workingDir().path().resolve("output.accdb")
            : "jdbc:ucanaccess:///");
        return switch (kind) {
            case QUERY -> Query.builder()
                .id(IdUtils.create()).type(Query.class.getName())
                .url(url)
                .accessFile(accessFile)
                .outputFiles(outputFiles)
                .outputDbFile(Property.ofValue(accessFile != null))
                .sql(Property.ofValue("CREATE TABLE t (id INTEGER)"))
                .build().run(runContext).getOutputFiles();
            case QUERIES -> Queries.builder()
                .id(IdUtils.create()).type(Queries.class.getName())
                .url(url)
                .accessFile(accessFile)
                .outputFiles(outputFiles)
                .outputDbFile(Property.ofValue(accessFile != null))
                .sql(Property.ofValue("CREATE TABLE t (id INTEGER);"))
                .build().run(runContext).getOutputFiles();
        };
    }
}
