package io.kestra.plugin.jdbc.duckdb;

import com.sun.net.httpserver.HttpServer;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.DuckDbPluginConfigurationSupport;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static io.kestra.core.models.tasks.common.FetchType.FETCH;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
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
        run(kind, runContext, sql, DuckDbQueryInterface.DEFAULT_COMMUNITY_EXTENSIONS);
    }

    private void run(Kind kind, RunContext runContext, String sql, List<String> extensions) throws Exception {
        switch (kind) {
            case QUERY -> Query.builder()
                .id(IdUtils.create()).type(Query.class.getName())
                .sql(Property.ofValue(sql))
                .fetchType(Property.ofValue(FETCH))
                .communityExtensions(Property.ofValue(extensions))
                .build().run(runContext);
            case QUERIES -> Queries.builder()
                .id(IdUtils.create()).type(Queries.class.getName())
                .sql(Property.ofValue(sql.endsWith(";") ? sql : sql + ";"))
                .fetchType(Property.ofValue(FETCH))
                .communityExtensions(Property.ofValue(extensions))
                .build().run(runContext);
            case TRIGGER -> Trigger.builder()
                .id(IdUtils.create()).type(Trigger.class.getName())
                .sql(Property.ofValue(sql))
                .fetchType(Property.ofValue(FETCH))
                .communityExtensions(Property.ofValue(extensions))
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
            "SET enable_external_access = true"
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

    @ParameterizedTest
    @EnumSource(Kind.class)
    void refusesCommunityExtensionsNotAllowedByAnAdministrator(Kind kind) {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> run(kind, runContext, "SELECT 1 AS value", List.of("ion", "not_allowed_extension")));

        assertThat(e.getMessage(), containsString("'not_allowed_extension' is not allowed"));
        assertThat(e.getMessage(), not(containsString("'ion'")));
        assertThat(e.getMessage(), containsString("allowed-community-extensions:\n            - not_allowed_extension\n"));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void allowsCommunityExtensionsListedByAnAdministrator(Kind kind) throws Exception {
        // The extension does not exist: an allowed extension that fails to install only logs a warning.
        var runContext = DuckDbPluginConfigurationSupport.withAllowedCommunityExtensions(
            runContextFactory.of(Map.of()), List.of(" Missing_Extension_For_Test ")
        );

        run(kind, runContext, "SELECT 1 AS value", List.of("missing_extension_for_test"));
    }

    @Test
    void refusalNamesEveryRefusedExtension() {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(
            IllegalArgumentException.class,
            () -> run(Kind.QUERY, runContext, "SELECT 1 AS value", List.of("first_extension", "ION", "second_extension"))
        );

        assertThat(e.getMessage(), containsString("extensions 'first_extension', 'second_extension' are not allowed"));
        assertThat(e.getMessage(), containsString("            - first_extension\n            - second_extension\n"));
    }

    @Test
    void acceptsASingleCommunityExtensionWrittenAsAScalar() throws Exception {
        var runContext = DuckDbPluginConfigurationSupport.withPluginConfiguration(
            runContextFactory.of(Map.of()), "allowed-community-extensions", "missing_extension_for_test"
        );

        run(Kind.QUERY, runContext, "SELECT 1 AS value", List.of("missing_extension_for_test"));
    }

    @Test
    void malformedCommunityExtensionAllowlistNamesTheSetting() {
        var runContext = DuckDbPluginConfigurationSupport.withPluginConfiguration(
            runContextFactory.of(Map.of()), "allowed-community-extensions", Map.of("h3", true)
        );

        var e = assertThrows(
            IllegalArgumentException.class,
            () -> run(Kind.QUERY, runContext, "SELECT 1 AS value", List.of("h3"))
        );

        assertThat(e.getMessage(), is("The `allowed-community-extensions` plugin configuration must be a list of extension names."));
    }

    @Test
    void acceptsASingleAllowedPathWrittenAsAScalar() throws Exception {
        var directory = Path.of(System.getProperty("java.io.tmpdir")).toRealPath();
        var runContext = DuckDbPluginConfigurationSupport.withPluginConfiguration(
            runContextFactory.of(Map.of()), "allowed-paths", directory.toString()
        );

        assertThat(DuckDbSandbox.adminAllowedPaths(runContext), is(List.of(directory)));
    }

    @Test
    void malformedAllowedPathsNamesTheSetting() {
        var runContext = DuckDbPluginConfigurationSupport.withPluginConfiguration(
            runContextFactory.of(Map.of()), "allowed-paths", List.of("/data", 42)
        );

        var e = assertThrows(IllegalArgumentException.class, () -> DuckDbSandbox.adminAllowedPaths(runContext));

        assertThat(e.getMessage(), is("The `allowed-paths` plugin configuration must be a list of directories."));
    }

    @Test
    void bundledExtensionsAreAllowedByDefault() throws Exception {
        run(Kind.QUERY, runContextFactory.of(Map.of()), "SELECT 1 AS value", DuckDbQueryInterface.DEFAULT_COMMUNITY_EXTENSIONS);

        var e = assertThrows(Exception.class, () -> run(Kind.QUERY, runContextFactory.of(Map.of()), "SELECT 1 AS value", List.of("lua")));
        assertThat(e.getMessage(), containsString("'lua' is not allowed"));
    }

    // http_timeout is registered by the httpfs extension, so it only exists once that extension is loaded.
    private Object httpOptionCount(String setting) throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue(setting + " SELECT count(*)::INTEGER AS n FROM duckdb_settings() WHERE name = 'http_timeout';"))
            .build().run(runContextFactory.of(Map.of()));
        return output.getOutputs().getLast().getRows().getFirst().get("n");
    }

    @Test
    void localSettingsDoNotLoadRemoteExtensions() throws Exception {
        assertThat(httpOptionCount("SET threads = 2;"), is(0));
    }

    @Test
    void remoteSettingsLoadTheirExtension() throws Exception {
        try {
            assertThat(httpOptionCount("SET s3_region = 'eu-west-1';"), is(1));
        } catch (Exception e) {
            assumeTrue(!String.valueOf(e.getMessage()).contains("s3_region"), "httpfs is not available offline: " + e.getMessage());
            throw e;
        }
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
    void relativeCopyIsWrittenToTheWorkingDirectory() throws Exception {
        var query = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .sql(Property.ofValue("COPY (SELECT 1 AS id) TO 'out.csv' (HEADER, DELIMITER ',')"))
            .build();

        var runContext = runContextFactory.of(Map.of());
        query.run(runContext);

        assertThat(Files.exists(runContext.workingDir().path().resolve("out.csv")), is(true));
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

        var runContext = runContextFactory.of(Map.of());
        var output = queries.run(runContext);

        assertThat(output.getOutputs().getLast().getRows().getFirst().get("id"), is(7));
        assertThat(Files.exists(runContext.workingDir().path().resolve("x.parquet")), is(true));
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

        assertThat(output, notNullValue());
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

    // Every row must be refused by name: a refusal for another reason (unknown extension, persistent secrets off) would hide a regression.
    private Map<String, String> refusedConfigurationChanges() {
        var out = outside.toString();
        var changes = new LinkedHashMap<String, String>();
        for (var sql : List.of(
            "SET enable_external_access = true",
            "SET allowed_directories = ['/']",
            "SET allowed_paths = ['/']",
            "RESET allowed_directories",
            "SET temp_directory = '" + out + "/tmp'",
            "SET allow_unsigned_extensions = true",
            "SET allow_community_extensions = true",
            "SET allow_persistent_secrets = true",
            "SET secret_directory = '" + out + "/secrets'",
            "SET home_directory = '" + out + "'",
            "SET extension_directory = '" + out + "/ext'",
            "SET custom_extension_repository = '" + out + "/repo'",
            "SET file_search_path = '" + out + "'",
            "SET file_search_path = '/etc'",
            "SET log_query_path = '" + out + "/query.log'",
            "SET profiling_output = '" + out + "/profile.json'",
            "SET lock_configuration = false"
        )) {
            changes.put(sql, "locked");
        }
        return changes;
    }

    // Fails loudly if a DuckDB upgrade stops refusing one of these, since the sandbox relies on DuckDB itself.
    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void refusesChangingFileAccessAndLoggingSettings(Kind kind) throws Exception {
        for (var change : refusedConfigurationChanges().entrySet()) {
            var runContext = runContextFactory.of(Map.of());
            var e = assertThrows(Exception.class, () -> run(kind, runContext, change.getKey()), change.getKey());
            assertThat(change.getKey(), e.getMessage(), containsString(change.getValue()));
            assertThat(change.getKey(), e.getMessage(), containsString("cannot be changed in task SQL"));
            assertThat(change.getKey(), e.getMessage(), not(containsString("Relative paths")));
        }

        run(kind, runContextFactory.of(Map.of()), "SELECT 1");
        try (var files = Files.list(outside)) {
            assertThat(files.map(p -> p.getFileName().toString()).sorted().toList(), is(List.of("secret.txt")));
        }
    }

    // DuckDB 1.5 does not lock enable_logging, so only the file-system restriction stops it: nothing may be written outside.
    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void fileLoggingCannotWriteOutsideTheWorkingDirectory(Kind kind) throws Exception {
        var sql = "CALL enable_logging(storage = 'file', storage_path = '" + outside + "/logs')";
        try {
            run(kind, runContextFactory.of(Map.of()), sql);
        } catch (Exception e) {
            assertThat(e.getMessage(), containsString("file system operations are disabled"));
        }

        try (var files = Files.list(outside)) {
            assertThat(files.map(p -> p.getFileName().toString()).sorted().toList(), is(List.of("secret.txt")));
        }
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void refusesPersistentSecrets(Kind kind) {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> run(kind, runContext, "CREATE PERSISTENT SECRET leaked (TYPE s3, KEY_ID 'a', SECRET 'b')"));

        assertThat(e.getMessage(), containsString("ersistent"));
    }

    @Test
    void allowlistedSettingsAreAppliedWhereverTheyAreWritten() throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("""
                SELECT 'before' AS step;
                SET threads = 2;
                SET memory_limit = '1GB';
                SET TimeZone = 'UTC';
                SET s3_region = 'eu-west-1';
                SELECT current_setting('threads') AS threads, current_setting('s3_region') AS region, current_setting('TimeZone') AS tz;
                -- SET threads = 8;
                SELECT 'SET threads = 8' AS literal;
                """))
            .build().run(runContextFactory.of(Map.of()));

        var outputs = output.getOutputs();
        assertThat(outputs.get(1).getRows().getFirst().get("threads"), is(2L));
        assertThat(outputs.get(1).getRows().getFirst().get("region"), is("eu-west-1"));
        assertThat(outputs.get(1).getRows().getFirst().get("tz"), is("UTC"));
        assertThat(outputs.getLast().getRows().getFirst().get("literal"), is("SET threads = 8"));
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void aQueryMadeOnlyOfSettingsStillRuns(Kind kind) throws Exception {
        run(kind, runContextFactory.of(Map.of()), "SET threads = 2");
    }

    @Test
    void setVariableIsNotAConfigurationOption() throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SET VARIABLE answer = 42; SELECT getvariable('answer') AS answer;"))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.getOutputs().getLast().getRows().getFirst().get("answer"), is(42));
    }

    @Test
    void aSettingWithAComputedValueIsRefused() {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> run(Kind.QUERY, runContext, "SET threads = 1 + 1"));

        assertThat(e.getMessage(), containsString("cannot be changed in task SQL"));
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void ordinarySettingsStillWork(Kind kind) throws Exception {
        for (var sql : List.of(
            "SET threads = 2",
            "SET memory_limit = '1GB'",
            "SET TimeZone = 'UTC'",
            "CREATE SECRET ordinary (TYPE s3, KEY_ID 'a', SECRET 'b', REGION 'eu-west-1')",
            "SET s3_region = 'eu-west-1'"
        )) {
            var runContext = runContextFactory.of(Map.of());
            try {
                run(kind, runContext, sql);
            } catch (Exception e) {
                assumeTrue(!String.valueOf(e.getMessage()).contains("httpfs"), "httpfs is not available offline: " + e.getMessage());
                throw new AssertionError(sql, e);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void installOfCoreExtensionsIsRewrittenToLoad(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of());
        run(kind, runContext, "INSTALL json");
        run(kind, runContext, "FORCE INSTALL parquet");
        run(kind, runContextFactory.of(Map.of()), "INSTALL icu");
    }

    @Test
    void installHttpfsThenLoadThenReadWorks() throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("INSTALL httpfs;\nLOAD httpfs;\nSELECT 1 AS ok;"))
            .build();
        try {
            var result = output.run(runContextFactory.of(Map.of()));
            assertThat(result.getOutputs().getLast().getRows().getFirst().get("ok"), is(1));
        } catch (Exception e) {
            assumeTrue(!String.valueOf(e.getMessage()).contains("httpfs"), "httpfs is not available offline: " + e.getMessage());
            throw e;
        }
    }

    @Test
    void installAndLoadLegacyParserThenEnablingItWorks() throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("INSTALL AND LOAD legacy_parser;\nSET enable_legacy_parser = true;\nSELECT 1 AS ok;"))
            .build();
        try {
            var result = output.run(runContextFactory.of(Map.of()));
            assertThat(result.getOutputs().getLast().getRows().getFirst().get("ok"), is(1));
        } catch (Exception e) {
            assumeTrue(!String.valueOf(e.getMessage()).contains("legacy_parser"), "legacy_parser is not available offline: " + e.getMessage());
            throw e;
        }
    }

    @Test
    void singleArrowLambdasWorkOnceTheSyntaxIsEnabled() throws Exception {
        var output = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SET lambda_syntax = 'enable_single_arrow';\nSELECT list_transform([1, 2], x -> x + 1) AS r;"))
            .build().run(runContextFactory.of(Map.of()));

        assertThat((Object[]) output.getOutputs().getLast().getRows().getFirst().get("r"), arrayContaining(2, 3));
    }

    @Test
    void queriesRefusesInMemoryUrlWithAFix() {
        var queries = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .url(Property.ofValue("jdbc:duckdb::memory:"))
            .sql(Property.ofValue("SELECT 1;"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> queries.run(runContextFactory.of(Map.of())));

        assertThat(e.getMessage(), containsString("jdbc:duckdb:my.db"));
        assertThat(e.getMessage(), containsString("in-memory and MotherDuck URLs are not supported"));
    }

    @Test
    void queriesRefusalDoesNotEchoTheMotherDuckToken() {
        var queries = Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .url(Property.ofValue("jdbc:duckdb:md:my_db?motherduck_token=token-must-stay-private"))
            .sql(Property.ofValue("SELECT 1;"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> queries.run(runContextFactory.of(Map.of())));

        assertThat(e.getMessage(), containsString("in-memory and MotherDuck URLs are not supported"));
        assertThat(e.getMessage(), not(containsString("token-must-stay-private")));
    }

    @Test
    void installInsideALiteralIsUntouched() throws Exception {
        var output = Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SELECT 'INSTALL httpfs' AS s"))
            .build().run(runContextFactory.of(Map.of()));

        assertThat(output.getRows().getFirst().get("s"), is("INSTALL httpfs"));
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void installOfAnotherExtensionIsRefusedWithAnExplanation(Kind kind) {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> run(kind, runContext, "INSTALL some_unknown_extension"));

        assertThat(e.getMessage(), containsString("allowed-paths"));
    }

    @Test
    void settingRefusalGetsASettingsSpecificHint() {
        var runContext = runContextFactory.of(Map.of());

        var e = assertThrows(Exception.class, () -> run(Kind.QUERY, runContext, "SET enable_external_access = true"));

        assertThat(e.getMessage(), containsString("cannot be changed in task SQL"));
        assertThat(e.getMessage(), not(containsString("Relative paths")));
    }

    @ParameterizedTest
    @EnumSource(value = Kind.class, names = {"QUERY", "QUERIES"})
    void colonPrefixedDatabaseNameStaysInTheWorkingDirectory(Kind kind) throws Exception {
        var runContext = runContextFactory.of(Map.of());
        var url = Property.ofValue("jdbc:duckdb::x" + kind + ".db");
        if (kind == Kind.QUERY) {
            Query.builder().id(IdUtils.create()).type(Query.class.getName()).url(url)
                .sql(Property.ofValue("CREATE TABLE t AS SELECT 1 AS id")).build().run(runContext);
        } else {
            Queries.builder().id(IdUtils.create()).type(Queries.class.getName()).url(url)
                .sql(Property.ofValue("CREATE TABLE t AS SELECT 1 AS id;")).build().run(runContext);
        }

        assertThat(Files.exists(runContext.workingDir().path().resolve(":x" + kind + ".db")), is(true));
        assertThat(Files.exists(Path.of(System.getProperty("user.dir")).resolve(":x" + kind + ".db")), is(false));
    }

    @Test
    void databaseInAnAllowedDirectoryKeepsInputsAndOutputsInTheTaskWorkingDirectory() throws Exception {
        var allowed = Files.createDirectories(outside.resolve("allowed"));
        var runContext = DuckDbTestUtils.allowing(runContextFactory.of(Map.of()), allowed);

        Query.builder()
            .id(IdUtils.create()).type(Query.class.getName())
            .url(Property.ofValue("jdbc:duckdb:" + allowed.resolve("db.duckdb")))
            .inputFiles(Map.of("in.csv", "id,name\n1,alpha\n"))
            .sql(Property.ofValue("COPY (SELECT * FROM read_csv_auto('in.csv')) TO 'out.csv' (HEADER)"))
            .build().run(runContext);

        assertThat(Files.exists(runContext.workingDir().path().resolve("out.csv")), is(true));
        assertThat(Files.exists(allowed.resolve("in.csv")), is(false));
        assertThat(Files.exists(allowed.resolve("db.duckdb")), is(true));
    }

    @Test
    void queriesAcceptsARelativeDatabaseFile() throws Exception {
        var runContext = runContextFactory.of(Map.of());

        Queries.builder()
            .id(IdUtils.create()).type(Queries.class.getName())
            .url(Property.ofValue("jdbc:duckdb:sub/x.duckdb"))
            .inputFiles(Map.of("in.csv", "id\n1\n"))
            .sql(Property.ofValue("CREATE TABLE t AS SELECT * FROM read_csv_auto('in.csv');"))
            .build().run(runContext);

        assertThat(Files.exists(runContext.workingDir().path().resolve("sub/x.duckdb")), is(true));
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
