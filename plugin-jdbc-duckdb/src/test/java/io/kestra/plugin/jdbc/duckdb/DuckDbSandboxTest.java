package io.kestra.plugin.jdbc.duckdb;

import com.sun.net.httpserver.HttpServer;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static io.kestra.core.models.tasks.common.FetchType.FETCH;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

@KestraTest
@Execution(ExecutionMode.SAME_THREAD)
class DuckDbSandboxTest {
    private static final String SECRET = "outside-secret";

    enum Kind {
        QUERY, QUERIES, TRIGGER
    }

    @Inject
    private RunContextFactory runContextFactory;

    private Path outside;

    @BeforeEach
    void createOutsideDirectory() throws Exception {
        outside = Files.createTempDirectory("duckdb-outside-").toRealPath();
        Files.writeString(outside.resolve("secret.txt"), SECRET);
    }

    @AfterEach
    void deleteOutsideDirectory() throws Exception {
        try (var walk = Files.walk(outside)) {
            for (var path : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }

    private void run(Kind kind, RunContext runContext, String sql) throws Exception {
        switch (kind) {
            case QUERY -> Query.builder()
                .id(IdUtils.create()).type(Query.class.getName())
                .sql(Property.ofValue(sql))
                .fetchType(Property.ofValue(FETCH))
                .build().run(runContext);
            case QUERIES -> Queries.builder()
                .id(IdUtils.create()).type(Queries.class.getName())
                .sql(Property.ofValue(sql.endsWith(";") ? sql : sql + ";"))
                .fetchType(Property.ofValue(FETCH))
                .build().run(runContext);
            case TRIGGER -> Trigger.builder()
                .id(IdUtils.create()).type(Trigger.class.getName())
                .sql(Property.ofValue(sql))
                .fetchType(Property.ofValue(FETCH))
                .build().runQuery(runContext);
        }
    }

    private List<String> blockedStatements(Path workingDirectory) {
        var out = outside.toString();
        return List.of(
            "SELECT * FROM read_text('" + out + "/secret.txt')",
            "SELECT * FROM read_csv('" + out + "/secret.txt')",
            "SELECT * FROM read_json('" + out + "/secret.txt')",
            "SELECT * FROM sniff_csv('" + out + "/secret.txt')",
            "SELECT * FROM glob('" + out + "/*')",
            "SELECT * FROM '" + out + "/secret.txt'",
            "COPY (SELECT 1 AS x) TO '" + out + "/written.csv'",
            "ATTACH '" + out + "/other.db' AS other",
            "EXPORT DATABASE '" + out + "/export'",
            "SELECT * FROM read_text('" + workingDirectory + "/../" + outside.getFileName() + "/secret.txt')",
            "SELECT * FROM read_text('" + workingDirectory + "/link/secret.txt')",
            "SET enable_external_access = true",
            "SET allowed_directories = ['/']",
            "SET file_search_path = '/'",
            "RESET allowed_directories",
            "SET lock_configuration = false"
        );
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void refusesHostFileAccess(Kind kind) throws Exception {
        var probe = runContextFactory.of(Map.of());
        var workingDirectory = Files.createDirectories(probe.workingDir().path().toRealPath());
        Files.createSymbolicLink(workingDirectory.resolve("link"), outside);

        for (var sql : blockedStatements(workingDirectory)) {
            var runContext = runContextFactory.of(Map.of());
            var staging = runContext.workingDir().path();
            Files.createDirectories(staging);
            Files.createSymbolicLink(staging.resolve("link"), outside);
            var statement = sql.replace(workingDirectory.toString(), staging.toRealPath().toString());

            assertThrows(Exception.class, () -> run(kind, runContext, statement), statement);
        }

        assertThat(Files.exists(outside.resolve("written.csv")), is(false));
        assertThat(Files.exists(outside.resolve("other.db")), is(false));
        assertThat(Files.exists(outside.resolve("export")), is(false));
    }

    @Test
    void refusalExplainsHowToFixIt() {
        var runContext = runContextFactory.of(Map.of());
        var e = assertThrows(Exception.class, () -> run(Kind.QUERY, runContext, "SELECT * FROM read_text('" + outside + "/secret.txt')"));

        assertThat(e.getMessage(), containsString("task working directory"));
        assertThat(e.getMessage(), containsString("allowed-paths"));
    }

    @Test
    void workingDirectoryStaysAccessible() throws Exception {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .inputFiles(Map.of("in.csv", "id,name\n1,alpha\n"))
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofExpression("SELECT id, name FROM read_csv_auto('{{ workingDir }}/in.csv')"))
            .build();

        var output = query.run(runContextFactory.of(Map.of()));

        assertThat(output.getRows(), hasSize(1));
        assertThat(output.getRows().getFirst().get("name"), is("alpha"));
    }

    @Test
    void relativeInputFilesAreRead() throws Exception {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .inputFiles(Map.of("in.csv", "id,name\n1,alpha\n"))
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SELECT id, name FROM read_csv_auto('in.csv')"))
            .build();

        var output = query.run(runContextFactory.of(Map.of()));

        assertThat(output.getRows().getFirst().get("name"), is("alpha"));
    }

    @Test
    void relativeGlobKeepsRelativeFilenames() throws Exception {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .inputFiles(Map.of("a/one-outcomes.csv", "id\n1\n", "b/two-outcomes.csv", "id\n2\n"))
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SELECT * FROM read_csv_auto('**/*-outcomes.csv', union_by_name=true, filename=true) ORDER BY id"))
            .build();

        var output = query.run(runContextFactory.of(Map.of()));

        assertThat(output.getRows(), hasSize(2));
        assertThat(output.getRows().getFirst().get("filename"), is("a/one-outcomes.csv"));
    }

    @Test
    void relativeCopyIsWrittenToTheWorkingDirectoryAndCaptured() throws Exception {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .sql(Property.ofValue("COPY (SELECT 1 AS id) TO 'out.csv' (HEADER, DELIMITER ',')"))
            .build();

        var output = query.run(runContextFactory.of(Map.of()));

        assertThat(output.getOutputFiles().containsKey("out.csv"), is(true));
        assertThat(Files.exists(Path.of(System.getProperty("user.dir")).resolve("out.csv")), is(false));
    }

    @Test
    void queriesReadsBackARelativeCopy() throws Exception {
        var queries = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("""
                COPY (SELECT 7 AS id) TO 'x.parquet' (FORMAT parquet);
                SELECT id FROM read_parquet('x.parquet');
                """))
            .build();

        var output = queries.run(runContextFactory.of(Map.of()));

        assertThat(output.getOutputs().getLast().getRows().getFirst().get("id"), is(7));
        assertThat(output.getOutputFiles().containsKey("x.parquet"), is(true));
    }

    @Test
    void pluginDirectoryIsRemovedAtTheEndOfTheTask() throws Exception {
        var before = pluginDirectories();

        Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .sql(Property.ofValue("SELECT 1"))
            .fetchType(Property.ofValue(FETCH))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(pluginDirectories(), is(before));
    }

    private static List<String> pluginDirectories() throws Exception {
        try (var list = Files.list(Path.of(System.getProperty("java.io.tmpdir")))) {
            return list.map(p -> p.getFileName().toString()).filter(n -> n.startsWith("kestra-duckdb-")).sorted().toList();
        }
    }

    @Test
    void rejectsStartupOptionsInTheUrl() {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .url(Property.ofValue("jdbc:duckdb::memory:;allow_unsigned_extensions=true"))
            .sql(Property.ofValue("SELECT 1"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> query.run(runContextFactory.of(Map.of())));

        assertThat(e.getMessage(), containsString("allow_unsigned_extensions"));
    }

    @Test
    void rejectsAnAbsoluteDatabaseOutsideAllowedPaths() {
        var target = outside.resolve("nested/db.duckdb");
        for (var kind : List.of(Kind.QUERY, Kind.QUERIES)) {
            Function<String, Exception> attempt = sql -> assertThrows(IllegalArgumentException.class, () -> {
                if (kind == Kind.QUERY) {
                    Query.builder().id(IdUtils.create()).type(Query.class.getName())
                        .url(Property.ofValue("jdbc:duckdb:" + target)).sql(Property.ofValue(sql)).build()
                        .run(runContextFactory.of(Map.of()));
                } else {
                    Queries.builder().id(IdUtils.create()).type(Queries.class.getName())
                        .url(Property.ofValue("jdbc:duckdb:" + target)).sql(Property.ofValue(sql + ";")).build()
                        .run(runContextFactory.of(Map.of()));
                }
            });
            assertThat(attempt.apply("CREATE TABLE t AS SELECT 1").getMessage(), containsString("allowed-paths"));
        }

        assertThat(Files.exists(outside.resolve("nested")), is(false));
    }

    @Test
    void allowsADatabaseInsideTheWorkingDirectory() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var database = Files.createDirectories(runContext.workingDir().path()).resolve("inside.duckdb");

        var output = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .url(Property.ofValue("jdbc:duckdb:" + database))
            .sql(Property.ofValue("CREATE TABLE t AS SELECT 1 AS id"))
            .build().run(runContext);

        assertThat(output, org.hamcrest.Matchers.notNullValue());
    }

    @Test
    void administratorAllowedPathsWidenTheSandbox() throws Exception {
        var allowed = Files.createDirectories(outside.resolve("allowed"));
        var file = allowed.resolve("allowed.txt");
        Files.writeString(file, "allowed");

        var output = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SELECT content FROM read_text('" + file + "')"))
            .build().run(DuckDbTestUtils.allowing(runContextFactory.of(Map.of()), allowed));
        assertThat(output.getRows().getFirst().get("content"), is("allowed"));

        var blocked = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .sql(Property.ofValue("SELECT * FROM read_text('" + outside + "/secret.txt')"))
            .build();
        assertThrows(Exception.class, () -> blocked.run(DuckDbTestUtils.allowing(runContextFactory.of(Map.of()), allowed)));

        var database = allowed.resolve("db.duckdb");
        Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .url(Property.ofValue("jdbc:duckdb:" + database))
            .sql(Property.ofValue("CREATE TABLE t AS SELECT 1 AS id"))
            .build().run(DuckDbTestUtils.allowing(runContextFactory.of(Map.of()), allowed));
        assertThat(Files.exists(database), is(true));
    }

    @Test
    void relativeDatabaseFileIsCreatedInTheWorkingDirectory() throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var name = IdUtils.create() + ".duckdb";

        Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .url(Property.ofValue("jdbc:duckdb:" + name))
            .sql(Property.ofValue("CREATE TABLE t AS SELECT 1 AS id"))
            .build().run(runContext);

        assertThat(Files.exists(runContext.workingDir().path().resolve(name)), is(true));
        assertThat(Files.exists(Path.of(System.getProperty("user.dir")).resolve(name)), is(false));
    }

    @Test
    void dynamicallyBuiltRelativePathsAreRefusedWithAnExplanation() {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .inputFiles(Map.of("in.csv", "id\n1\n"))
            .sql(Property.ofValue("SELECT * FROM read_csv_auto('in' || '.csv')"))
            .build().run(runContext));

        assertThat(e.getMessage(), containsString("{{ workingDir }}"));
    }

    @Test
    void triggerReadsAllowedPathsFromItsOwnTypeConfiguration() throws Exception {
        var forTrigger = Files.createDirectories(Path.of("/tmp/kestra-duckdb-allowed-for-trigger"));
        var forQuery = Files.createDirectories(Path.of("/tmp/kestra-duckdb-allowed-for-query"));
        var triggerFile = forTrigger.resolve(IdUtils.create() + ".txt");
        var queryFile = forQuery.resolve(IdUtils.create() + ".txt");
        Files.writeString(triggerFile, "trigger");
        Files.writeString(queryFile, "query");
        try {
            var flow = io.kestra.core.models.flows.Flow.builder().id(IdUtils.create()).namespace("company.team").revision(1).build();
            var trigger = Trigger.builder()
                .id(IdUtils.create()).type(Trigger.class.getName())
                .fetchType(Property.ofValue(FETCH))
                .sql(Property.ofValue("SELECT content FROM read_text('" + triggerFile + "')"))
                .build();

            var output = trigger.runQuery(runContextFactory.of(flow, trigger));
            assertThat(output.getRows().getFirst().get("content"), is("trigger"));

            var other = Trigger.builder()
                .id(IdUtils.create()).type(Trigger.class.getName())
                .fetchType(Property.ofValue(FETCH))
                .sql(Property.ofValue("SELECT content FROM read_text('" + queryFile + "')"))
                .build();
            assertThrows(Exception.class, () -> other.runQuery(runContextFactory.of(flow, other)));
        } finally {
            Files.deleteIfExists(triggerFile);
            Files.deleteIfExists(queryFile);
        }
    }

    @Test
    void remoteFilesCanStillBeRead() throws Exception {
        var server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/data.csv", exchange -> {
            var body = "id,name\n1,remote\n".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "text/csv");
            exchange.sendResponseHeaders(200, body.length);
            try (var out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        try {
            var query = Query.builder()
                .id(IdUtils.create()).type(Query.class.getName())
                .fetchType(Property.ofValue(FETCH))
                .sql(Property.ofValue("SELECT name FROM read_csv_auto('http://127.0.0.1:" + server.getAddress().getPort() + "/data.csv')"))
                .build();

            try {
                var output = query.run(runContextFactory.of(Map.of()));
                assertThat(output.getRows().getFirst().get("name"), is("remote"));
            } catch (Exception e) {
                // httpfs is downloaded on first use: skip rather than fail when the extension repository is unreachable.
                var message = String.valueOf(e.getMessage());
                assumeTrue(!(message.contains("httpfs") || message.contains("Extension") || message.contains("extension")
                    || message.contains("unsuccessful or closed pending query result")), "httpfs is not available offline: " + message);
                throw e;
            }
        } finally {
            server.stop(0);
        }
    }
}
