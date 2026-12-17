package io.kestra.plugin.jdbc.duckdb;

import com.google.common.collect.ImmutableMap;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.DuckDbPluginConfigurationSupport;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import jakarta.inject.Inject;
import org.apache.commons.io.FileUtils;
import org.apache.commons.io.IOUtils;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

import static io.kestra.core.models.tasks.common.FetchType.*;
import static io.kestra.plugin.jdbc.duckdb.DuckDbTestUtils.getCsvSourceUri;
import static io.kestra.plugin.jdbc.duckdb.DuckDbTestUtils.getDatabaseFileSourceUri;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * See :
 * - https://duckdb.org/docs/sql/data_types/overview
 */
@KestraTest
class DuckDbTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    private static final String MOTHER_DUCK_TOKEN = "";

    @Test
    void selectFromExistingFileInUrl() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        URL resource = DuckDbTest.class.getClassLoader().getResource("db/duck.db");
        DuckDbTestUtils.allowing(runContext, Path.of(Objects.requireNonNull(resource).getPath()).getParent());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .url(Property.ofValue("jdbc:duckdb:" + Objects.requireNonNull(resource).getPath()))
            .sql(Property.ofValue("SELECT * FROM duck_types"))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);
        assertThat(runOutput.getRow(), notNullValue());

        assertThat(runOutput.getRow().get("t_null"), is(nullValue()));
        assertThat(runOutput.getRow().get("t_bigint"), is(9223372036854775807L));
        assertThat(runOutput.getRow().get("t_boolean"), is(true));
        assertThat(runOutput.getRow().get("t_date"), is(LocalDate.parse("1992-09-20")));
        assertThat(runOutput.getRow().get("t_double"), is(12345.12345D));
        assertThat(runOutput.getRow().get("t_decimal"), is(BigDecimal.valueOf(12345123L, 3)));
        assertThat(runOutput.getRow().get("t_hugeint"), is("9223372036854775807"));
        assertThat(runOutput.getRow().get("t_integer"), is(2147483647));
        assertThat(runOutput.getRow().get("t_interval"), is("28 days"));
        assertThat(runOutput.getRow().get("t_real"), is(123.456F));
        assertThat(runOutput.getRow().get("t_smallint"), is((short) 127));
        assertThat(runOutput.getRow().get("t_timestamp"), is(ZonedDateTime.parse("2020-06-10T15:55:23.383345+02:00[Europe/Paris]")));
        assertThat(runOutput.getRow().get("t_timestamptz"), is(OffsetDateTime.parse("2001-08-22T10:04:05.321Z")));
        assertThat(runOutput.getRow().get("t_tinyint"), is(127));
        assertThat(runOutput.getRow().get("t_ubigint"), is("9223372036854775807"));
        assertThat(runOutput.getRow().get("t_uinteger"), is(2147483647L));
        assertThat(runOutput.getRow().get("t_usmallint"), is(32767));
        assertThat(runOutput.getRow().get("t_utinyint"), is((short) 127));
        assertThat(runOutput.getRow().get("t_varchar"), is("test"));
        assertThat(runOutput.getRow().get("t_enum"), is("happy"));
    }

    @Test
    void selectFromExistingFileInUrlWithParameters() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        URL resource = DuckDbTest.class.getClassLoader().getResource("db/duck.db");
        DuckDbTestUtils.allowing(runContext, Path.of(Objects.requireNonNull(resource).getPath()).getParent());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .url(Property.ofValue("jdbc:duckdb:" + Objects.requireNonNull(resource).getPath()))
            .parameters(Property.ofValue(Map.of("num", 2147483647)))
            .sql(Property.ofValue("SELECT * FROM duck_types WHERE t_integer = :num"))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);
        assertThat(runOutput.getRow(), notNullValue());

        assertThat(runOutput.getRow().get("t_integer"), is(2147483647));
    }

    @Test
    void parametersLeaveCastsUntouched() throws Exception {
        // #1079: '::INTEGER' must not become a placeholder
        var runContext = runContextFactory.of(ImmutableMap.of());

        var task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .parameters(Property.ofValue(Map.of("x", 7)))
            .sql(Property.ofValue("SELECT '7'::INTEGER AS casted, :x AS bound"))
            .build();

        var runOutput = task.run(runContext);

        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("casted"), is(7));
        assertThat(runOutput.getRow().get("bound"), is(7));
    }

    @Test
    void nullParameterFromYamlIsBound() throws Exception {
        // rendering drops null-valued entries, so :x must still be replaced
        var runContext = runContextFactory.of(ImmutableMap.of());

        var task = JacksonMapper.ofYaml().readValue(
            """
            id: duckdb_null_parameter
            type: io.kestra.plugin.jdbc.duckdb.Query
            fetchType: FETCH_ONE
            sql: SELECT :x IS NULL AS n, :y AS y
            parameters:
              x: null
              y: 1
            """,
            Query.class
        );

        var runOutput = task.run(runContext);

        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("n"), is(true));
        assertThat(runOutput.getRow().get("y"), is(1));
    }

    @Test
    void parametersLeaveStringLiteralsUntouched() throws Exception {
        var runContext = runContextFactory.of(ImmutableMap.of());

        var task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .parameters(Property.ofValue(Map.of("label", "morning")))
            .sql(Property.ofValue("SELECT '10:30' AS at, :label AS label, :label AS again"))
            .build();

        var runOutput = task.run(runContext);

        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("at"), is("10:30"));
        assertThat(runOutput.getRow().get("label"), is("morning"));
        assertThat(runOutput.getRow().get("again"), is("morning"));
    }

    @Test
    void queryContinuesWhenCommunityExtensionInstallFails() throws Exception {
        RunContext runContext = DuckDbPluginConfigurationSupport.withAllowedCommunityExtensions(
            runContextFactory.of(ImmutableMap.of()), List.of("missing_extension_for_test")
        );

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .communityExtensions(Property.ofValue(List.of("missing_extension_for_test")))
            .sql(Property.ofValue("SELECT 1 AS value"))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);

        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("value"), is(1));
    }

    @Test
    void afterSQLDoesNotFailWithConnectionClosed() throws Exception {
        // Reproduces https://github.com/kestra-io/plugin-jdbc/issues/988:
        // Query with afterSQL and no `parameters` used to always fail with "Connection was closed"
        // because DuckDB's createStatement() returns a PreparedStatement, and the afterSQL execution
        // path was calling execute(sql) followed by an unconditional execute() on that same statement.
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .sql(Property.ofValue("SELECT 42 AS answer"))
            .afterSQL(Property.ofValue("SELECT 1"))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);

        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("answer"), is(42));
    }

    @Test
    void afterSQLExecutesInSameTransaction() throws Exception {
        // afterSQL must actually take effect (in the same transaction as the main query),
        // and the main query's result must reflect the state *before* afterSQL ran.
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Query create = Query.builder()
            .fetchType(Property.ofValue(NONE))
            .outputDbFile(Property.ofValue(true))
            .sql(Property.ofValue("CREATE TABLE duck_after_sql (text_column VARCHAR)"))
            .build();
        Query.Output createOutput = create.run(runContext);

        Query insert = Query.builder()
            .fetchType(Property.ofValue(NONE))
            .databaseUri(Property.ofValue(createOutput.getDatabaseUri().toString()))
            .outputDbFile(Property.ofValue(true))
            .sql(Property.ofValue("INSERT INTO duck_after_sql VALUES ('pending')"))
            .build();
        Query.Output insertOutput = insert.run(runContext);

        Query taskWithAfterSQL = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .databaseUri(Property.ofValue(insertOutput.getDatabaseUri().toString()))
            .outputDbFile(Property.ofValue(true))
            .sql(Property.ofValue("SELECT text_column FROM duck_after_sql WHERE text_column = 'pending'"))
            .afterSQL(Property.ofValue("UPDATE duck_after_sql SET text_column = 'processed'"))
            .build();

        Query.Output runOutput = taskWithAfterSQL.run(runContext);
        assertThat(runOutput.getRow().get("text_column"), is("pending"));

        Query verify = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .databaseUri(Property.ofValue(runOutput.getDatabaseUri().toString()))
            .sql(Property.ofValue("SELECT text_column FROM duck_after_sql"))
            .build();

        Query.Output verifyOutput = verify.run(runContext);
        assertThat(verifyOutput.getRow().get("text_column"), is("processed"));
    }

    @Test
    void afterSQLFailurePropagatesActualErrorNotConnectionClosed() throws Exception {
        // Reproduces https://github.com/kestra-io/plugin-jdbc/issues/988: when afterSQL itself fails,
        // the real SQL error must propagate (and trigger a rollback), instead of being masked by a
        // "Connection was closed" error caused by the afterSQL execution bug.
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Query taskWithFailingAfterSQL = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .sql(Property.ofValue("SELECT 42 AS answer"))
            .afterSQL(Property.ofValue("UPDATE non_existent_table SET x = 'y'"))
            .build();

        SQLException exception = assertThrows(SQLException.class, () -> taskWithFailingAfterSQL.run(runContext));
        assertThat(exception.getMessage(), not(containsString("Connection was closed")));
        assertThat(exception.getMessage(), not(containsString("Query to execute was not specified")));
    }

    @Test
    void selectFromExistingFileInParameter() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        URL resource = DuckDbTest.class.getClassLoader().getResource("db/duck.db");
        DuckDbTestUtils.allowing(runContext, Path.of(Objects.requireNonNull(resource).getPath()).getParent());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .url(Property.ofValue("jdbc:duckdb:"))
            .databaseFile(Path.of(Objects.requireNonNull(resource).toURI()))
            .sql(Property.ofValue("SELECT * FROM duck_types"))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);
        assertThat(runOutput.getRow(), notNullValue());

        assertThat(runOutput.getRow().get("t_null"), is(nullValue()));
        assertThat(runOutput.getRow().get("t_bigint"), is(9223372036854775807L));
        assertThat(runOutput.getRow().get("t_boolean"), is(true));
        assertThat(runOutput.getRow().get("t_date"), is(LocalDate.parse("1992-09-20")));
        assertThat(runOutput.getRow().get("t_double"), is(12345.12345D));
        assertThat(runOutput.getRow().get("t_decimal"), is(BigDecimal.valueOf(12345123L, 3)));
        assertThat(runOutput.getRow().get("t_hugeint"), is("9223372036854775807"));
        assertThat(runOutput.getRow().get("t_integer"), is(2147483647));
        assertThat(runOutput.getRow().get("t_interval"), is("28 days"));
        assertThat(runOutput.getRow().get("t_real"), is(123.456F));
        assertThat(runOutput.getRow().get("t_smallint"), is((short) 127));
        assertThat(runOutput.getRow().get("t_timestamp"), is(ZonedDateTime.parse("2020-06-10T15:55:23.383345+02:00[Europe/Paris]")));
        assertThat(runOutput.getRow().get("t_timestamptz"), is(OffsetDateTime.parse("2001-08-22T10:04:05.321Z")));
        assertThat(runOutput.getRow().get("t_tinyint"), is(127));
        assertThat(runOutput.getRow().get("t_ubigint"), is("9223372036854775807"));
        assertThat(runOutput.getRow().get("t_uinteger"), is(2147483647L));
        assertThat(runOutput.getRow().get("t_usmallint"), is(32767));
        assertThat(runOutput.getRow().get("t_utinyint"), is((short) 127));
        assertThat(runOutput.getRow().get("t_varchar"), is("test"));
        assertThat(runOutput.getRow().get("t_enum"), is("happy"));
    }

    static Stream<String> nullOrFilledDuckDbUrl() {
        return Stream.of(
            null,
            "jdbc:duckdb:/tmp/" + IdUtils.create() + ".db"
        );
    }

    @Disabled("Requires a Mother Duck token")
    @Test
    void selectWithMotherDuckUrl() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .url(Property.ofValue("jdbc:duckdb:md:my_db?motherduck_token=" + MOTHER_DUCK_TOKEN))
            .sql(Property.ofValue("""
                SELECT created_date, agency, complaint_type, landmark, resolution_description
                FROM sample_data.nyc.service_requests
                WHERE created_date >= '2021-01-01' AND created_date <= '2021-01-31' LIMIT 100;
                """))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);
        assertThat(runOutput.getRows(), notNullValue());
        assertThat(runOutput.getRows().getFirst().size(), is(5));
    }

    @Disabled("Requires a Mother Duck token")
    @Test
    void selectWithMotherDuckUrlAndParameters() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        Query task = Query.builder()
            .fetchType(Property.ofValue(FETCH))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .url(Property.ofValue("jdbc:duckdb:md:my_db?motherduck_token=" + MOTHER_DUCK_TOKEN))
            .parameters(Property.ofValue(Map.of(
                "type", "Street Condition"
            )))
            .sql(Property.ofValue("""
                SELECT created_date, agency, complaint_type, landmark, resolution_description
                FROM sample_data.nyc.service_requests
                WHERE complaint_type = :type LIMIT 100;
                """))
            .build();

        AbstractJdbcQuery.Output runOutput = task.run(runContext);
        assertThat(runOutput.getRows(), notNullValue());
        assertThat(runOutput.getRows().size(), is(100));
        runOutput.getRows().forEach(row -> assertThat(row.get("complaint_type"), is("Street Condition")));
    }

    @Test
    void queryWithExistingFileAndOutputDatabase() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        //Retrieve DB file from resources folder
        URI dbSource = getDatabaseFileSourceUri(storageInterface);

        //Original query
        var originalSelect = Query.builder()
            .fetchType(Property.ofValue(FETCH))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .databaseUri(Property.ofValue(dbSource.toString()))
            .sql(Property.ofValue("SELECT * FROM new_table;"))
            .build().run(runContext);

        assertThat(originalSelect.getRows(), notNullValue());
        List<Integer> outputs = originalSelect.getRows().stream().map(m -> (int) m.get("i")).toList();
        assertThat(outputs, hasSize(3));
        assertThat(outputs.toArray(), arrayContainingInAnyOrder(1, 2, 3));

        //Insert data and output DB file
        var update = Query.builder()
            .fetchType(Property.ofValue(NONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .databaseUri(Property.ofValue(dbSource.toString()))
            .sql(Property.ofValue("INSERT  INTO new_table (i) VALUES (4);"))
            .outputDbFile(Property.ofValue(true))
            .build().run(runContext);

        //Check output
        var check = Query.builder()
            .fetchType(Property.ofValue(FETCH))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .databaseUri(Property.ofValue(update.getDatabaseUri().toString())) // use output db from last task
            .sql(Property.ofValue("SELECT * FROM new_table;"))
            .build().run(runContext);

        assertThat(check.getRows(), notNullValue());
        List<Integer> checkOutputs = check.getRows().stream().map(m -> (int) m.get("i")).toList();
        assertThat(checkOutputs, hasSize(4));
        assertThat(checkOutputs.toArray(), arrayContainingInAnyOrder(1, 2, 3, 4));
    }

    @Test
    void createLocalDbAndOutputDatabaseFile() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        //Create DB and Output file
        URI source = getCsvSourceUri(storageInterface);

        var createTable = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .inputFiles(Map.of("in.csv", source.toString()))
            .outputFiles(Property.ofValue(List.of("out")))
            .sql(Property.ofValue("CREATE TABLE new_tbl AS SELECT * FROM read_csv_auto('in.csv', header=True);"))
            .outputDbFile(Property.ofValue(true))
            .build()
            .run(runContext);

        //Check table exists
        var getTable = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .databaseUri(Property.ofValue(createTable.getDatabaseUri().toString()))
            .fetchType(Property.ofValue(FETCH))
            .sql(Property.ofValue("SELECT * FROM new_tbl;"))
            .build()
            .run(runContext);

        assertThat(getTable.getRows(), notNullValue());
        assertThat(getTable.getRows().size(), is(10));
        assertThat(getTable.getRows().getFirst().size(), is(12));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT [1, 2, 3] AS result",
        "SELECT array_value(1, 2, 3) AS result;"

    })
    void selectWithDuckDbArray(String sql) throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue(sql))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
        assertThat(result.getRows().size(), is(1));
        Object[] resultInteger = (Object[]) result.getRows().getFirst().get("result");
        assertThat(resultInteger, arrayContainingInAnyOrder(1, 2, 3));
    }

    @Test
    void selectWithDuckDbArray_nestedArray() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("SELECT array_value(array_value(1, 2), array_value(3, 4)) as result;"))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
        assertThat(result.getRows().size(), is(1));
        Object[] resultInteger = (Object[]) result.getRows().getFirst().get("result");
        assertThat(resultInteger, is(notNullValue()));
        assertThat(resultInteger.length, is(2));

        Object[] firstArray = (Object[]) resultInteger[0];
        assertThat(firstArray, arrayContainingInAnyOrder(1, 2));

        Object[] secondArray = (Object[]) resultInteger[1];
        assertThat(secondArray, arrayContainingInAnyOrder(3, 4));
    }

    @Test
    void selectWithDuckDbArray_specialFunction_bid() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("""
                SELECT array_value(1, 2, 3);
                """))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
    }

    @ParameterizedTest
    @MethodSource("incorrectUrl")
    void urlNotCorrectFormat_shouldThrowException(Property<String> url) {
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .url(url)
            .fetchType(Property.ofValue(FETCH_ONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("SELECT array_value(1, 2, 3);"))
            .build();

        assertThrows(IllegalArgumentException.class, () -> task.run(runContext));
    }

    public static Stream<Arguments> incorrectUrl() {
        return Stream.of(
            Arguments.of(Property.ofValue("")), //Empty URL
            Arguments.of(Property.ofValue("jdbc:postgresql://127.0.0.1:64790/kestra")) // Incorrect scheme
        );
    }

    @Test
    void selectWithStructAndJson() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        // Create a JSON file in storage
        String jsonContent = "{\"a\":{\"b\":1}}";
        URI jsonFileUri = storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            new URI("/" + IdUtils.create() + ".json"),
            new java.io.ByteArrayInputStream(jsonContent.getBytes(StandardCharsets.UTF_8))
        );

        // Query that selects both STRUCT and JSON types
        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .inputFiles(Map.of("data.json", jsonFileUri.toString()))
            .sql(Property.ofValue("SELECT a AS a_struct, a::JSON AS a_json FROM read_json('data.json')"))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
        assertThat(result.getRows().size(), is(1));
        
        Map<String, Object> row = result.getRows().getFirst();
        
        // Verify STRUCT type is converted to Map/Object (not throwing exception)
        Object aStruct = row.get("a_struct");
        assertThat(aStruct, notNullValue());
        // STRUCT should be converted to a Map or Object, not a DuckDBStruct instance
        assertThat(aStruct instanceof Map || aStruct instanceof String, is(true));
        
        // Verify JSON type is converted to Map/Object
        Object aJson = row.get("a_json");
        assertThat(aJson, notNullValue());
        // JSON should be converted to a Map/Object
        assertThat(aJson instanceof Map, is(true));
        
        // Verify the content - both should have the nested structure
        if (aStruct instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> structMap = (Map<String, Object>) aStruct;
            assertThat(structMap.containsKey("b"), is(true));
            assertThat(structMap.get("b"), is(1));
        }
        
        if (aJson instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> jsonMap = (Map<String, Object>) aJson;
            assertThat(jsonMap.containsKey("b"), is(true));
            assertThat(jsonMap.get("b"), is(1));
        }
    }

    @Test
    void selectJsonOfAnyValueType() throws Exception {
        var runContext = runContextFactory.of(ImmutableMap.of());

        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("""
                SELECT
                    '{"ok": true}'::JSON AS object_value,
                    '[1, 2, 3]'::JSON AS array_value,
                    '42'::JSON AS number_value,
                    '"hello"'::JSON AS string_value,
                    'null'::JSON AS null_value
                """))
            .fetchType(Property.ofValue(FETCH_ONE))
            .build()
            .run(runContext);

        var row = result.getRow();
        assertThat(row, notNullValue());
        assertThat(row.get("object_value"), is(Map.of("ok", true)));
        assertThat(row.get("array_value"), is(List.of(1, 2, 3)));
        assertThat(row.get("number_value"), is(42));
        assertThat(row.get("string_value"), is("hello"));
        assertThat(row.containsKey("null_value"), is(true));
        assertThat(row.get("null_value"), nullValue());
    }

    @Test
    void selectWithStructOnly() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        // Test with a simple STRUCT
        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("SELECT {'key1': 1, 'key2': 'value'} AS struct_col"))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
        assertThat(result.getRows().size(), is(1));
        
        Map<String, Object> row = result.getRows().getFirst();
        Object structCol = row.get("struct_col");
        
        // Should not throw exception - STRUCT should be converted
        assertThat(structCol, notNullValue());
        assertThat(structCol instanceof Map || structCol instanceof String, is(true));
    }

    @Test
    void selectWithJsonOnly() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        // Test with a JSON type
        var result = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofValue("SELECT '{\"key\": \"value\", \"number\": 42}'::JSON AS json_col"))
            .fetchType(Property.ofValue(FETCH))
            .build()
            .run(runContext);

        assertThat(result.getRows(), notNullValue());
        assertThat(result.getRows().size(), is(1));
        
        Map<String, Object> row = result.getRows().getFirst();
        Object jsonCol = row.get("json_col");
        
        // Should not throw exception - JSON should be parsed
        assertThat(jsonCol, notNullValue());
        assertThat(jsonCol instanceof Map, is(true));
        
        // Verify content
        if (jsonCol instanceof Map) {
            @SuppressWarnings("unchecked")
            Map<String, Object> jsonMap = (Map<String, Object>) jsonCol;
            assertThat(jsonMap.containsKey("key"), is(true));
            assertThat(jsonMap.get("key"), is("value"));
            assertThat(jsonMap.get("number"), is(42));
        }
    }

    @Test
    void queryWithPebbleInputRendering() throws Exception {
        var runContext = runContextFactory.of(ImmutableMap.of("filterId", 1));

        var task = Query.builder()
            .fetchType(Property.ofValue(FETCH_ONE))
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .sql(Property.ofExpression("SELECT * FROM (VALUES (1, 'Alice'), (2, 'Bob')) AS t(id, name) WHERE id = {{ filterId }};"))
            .build();

        var runOutput = task.run(runContext);
        assertThat(runOutput.getRow(), notNullValue());
        assertThat(runOutput.getRow().get("name"), is("Alice"));
    }

    @Test
    void autoOutputFiles() throws Exception {
        URI source = getCsvSourceUri(storageInterface);
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .inputFiles(Map.of("in.csv", source.toString()))
            .fetchType(Property.ofValue(FETCH_ONE))
            .sql(Property.ofExpression("COPY (SELECT id, name FROM read_csv_auto('in.csv', header=True) WHERE id = 4814976) TO '{{ workingDir }}/auto_out.csv' (HEADER, DELIMITER ',');"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("auto_out.csv"), is(true));
        assertThat(runOutput.getOutputFiles().containsKey("in.csv"), is(false));

        String content = IOUtils.toString(
            storageInterface.get(TenantService.MAIN_TENANT, null, runOutput.getOutputFiles().get("auto_out.csv")),
            StandardCharsets.UTF_8
        );
        assertThat(content, is("id,name\n4814976,Viva\n"));
    }

    @Test
    void autoOutputFilesWithRelativeDirectory() throws Exception {
        URI source = getCsvSourceUri(storageInterface);
        RunContext runContext = runContextFactory.of(Map.of());

        Files.createDirectories(runContext.workingDir().path().resolve("exports"));

        Query task = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .inputFiles(Map.of("in.csv", source.toString()))
            .fetchType(Property.ofValue(FETCH_ONE))
            .sql(Property.ofExpression("COPY (SELECT id, name FROM read_csv_auto('in.csv', header=True) WHERE id = 1010871) TO '{{ workingDir }}/exports/data.csv' (HEADER, DELIMITER ',');"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("exports/data.csv"), is(true));
        assertThat(runOutput.getOutputFiles().containsKey("in.csv"), is(false));

        String content = IOUtils.toString(
            storageInterface.get(TenantService.MAIN_TENANT, null, runOutput.getOutputFiles().get("exports/data.csv")),
            StandardCharsets.UTF_8
        );
        assertThat(content, is("id,name\n1010871,Voomm\n"));
    }

    @Test
    void backwardCompatibilityOutputFiles() throws Exception {
        URI source = getCsvSourceUri(storageInterface);
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .timeZoneId(Property.ofValue("Europe/Paris"))
            .inputFiles(Map.of("in.csv", source.toString()))
            .outputFiles(Property.ofValue(List.of("out")))
            .fetchType(Property.ofValue(FETCH_ONE))
            .sql(Property.ofExpression("COPY (SELECT id, name FROM read_csv_auto('in.csv', header=True) WHERE id = 4814976) TO '{{ outputFiles.out }}' (HEADER, DELIMITER ',');"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("out"), is(true));

        String content = IOUtils.toString(
            storageInterface.get(TenantService.MAIN_TENANT, null, runOutput.getOutputFiles().get("out")),
            StandardCharsets.UTF_8
        );
        assertThat(content, is("id,name\n4814976,Viva\n"));
    }

    @Test
    void emptyOutputFiles() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .sql(Property.ofValue("SELECT 1 AS col;"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().isEmpty(), is(true));
    }

    @Test
    void autoOutputFilesExclusions() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        Queries task = Queries.builder()
            .sql(Property.ofExpression("""
                COPY (SELECT 1 AS id) TO '{{ workingDir }}/app.db_summary.csv' (HEADER, DELIMITER ',');
                COPY (SELECT 1 AS id) TO '{{ workingDir }}/temp_data.tmp' (HEADER, DELIMITER ',');
                COPY (SELECT 1 AS id) TO '{{ workingDir }}/extra.wal' (HEADER, DELIMITER ',');
                ATTACH '{{ workingDir }}/other.db' AS other_db;
                CREATE TABLE other_db.tbl AS SELECT 1 AS id;
                """))
            .build();

        Queries.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("app.db_summary.csv"), is(true));
        assertThat(runOutput.getOutputFiles().containsKey("temp_data.tmp"), is(false));
        assertThat(runOutput.getOutputFiles().containsKey("extra.wal"), is(false));
        assertThat(runOutput.getOutputFiles().containsKey("other.db"), is(false));
    }

    @Test
    void customUrlDoesNotCaptureOutsideWorkingDir() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        Path outsideDir = Files.createTempDirectory("outside-duckdb");
        try {
            Path outsideDb = outsideDir.resolve("custom.db");
            Files.writeString(outsideDir.resolve("outside_file.txt"), "hello");
            DuckDbTestUtils.allowing(runContext, outsideDir.toRealPath());

            Query task = Query.builder()
                .url(Property.ofValue("jdbc:duckdb:" + outsideDb.toAbsolutePath()))
                .sql(Property.ofValue("SELECT 1 AS col;"))
                .build();

            Query.Output runOutput = task.run(runContext);

            assertThat(runOutput.getOutputFiles(), notNullValue());
            assertThat(runOutput.getOutputFiles().containsKey("outside_file.txt"), is(false));
            assertThat(runOutput.getOutputFiles().isEmpty(), is(true));
        } finally {
            FileUtils.deleteDirectory(outsideDir.toFile());
        }
    }

    @Test
    void symlinkOutsideWorkingDirNotCaptured() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        Path outsideFile = Files.createTempFile("outside", ".csv");
        try {
            Files.writeString(outsideFile, "secret,data\n1,2\n");
            Path symlink = runContext.workingDir().path().resolve("link_to_outside.csv");
            Files.createSymbolicLink(symlink, outsideFile);

            Query task = Query.builder()
                .sql(Property.ofExpression("COPY (SELECT 1 AS id) TO '{{ workingDir }}/safe.csv' (HEADER, DELIMITER ',');"))
                .build();

            Query.Output runOutput = task.run(runContext);

            assertThat(runOutput.getOutputFiles(), notNullValue());
            assertThat(runOutput.getOutputFiles().containsKey("safe.csv"), is(true));
            assertThat(runOutput.getOutputFiles().containsKey("link_to_outside.csv"), is(false));
        } finally {
            Files.deleteIfExists(outsideFile);
        }
    }

    @Test
    void optOutCaptureOutputFiles() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .captureOutputFiles(Property.ofValue(false))
            .sql(Property.ofExpression("COPY (SELECT 1 AS id) TO '{{ workingDir }}/opt_out.csv' (HEADER, DELIMITER ',');"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("opt_out.csv"), is(false));
        assertThat(runOutput.getOutputFiles().isEmpty(), is(true));
    }

    @Test
    void overwrittenFileIsCaptured() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());
        Path file = runContext.workingDir().path().resolve("data.csv");
        Files.writeString(file, "initial");

        Query task = Query.builder()
            .sql(Property.ofExpression("COPY (SELECT 100 AS id, 'updated' AS val) TO '{{ workingDir }}/data.csv' (HEADER, DELIMITER ',');"))
            .build();

        Query.Output runOutput = task.run(runContext);

        assertThat(runOutput.getOutputFiles(), notNullValue());
        assertThat(runOutput.getOutputFiles().containsKey("data.csv"), is(true));

        String content = IOUtils.toString(
            storageInterface.get(TenantService.MAIN_TENANT, null, runOutput.getOutputFiles().get("data.csv")),
            StandardCharsets.UTF_8
        );
        assertThat(content, containsString("updated"));
    }

    @Test
    void maxCapturedFilesExceededThrowsException() {
        RunContext runContext = runContextFactory.of(Map.of());

        Queries task = Queries.builder()
            .maxCapturedFiles(Property.ofValue(1))
            .sql(Property.ofExpression("""
                COPY (SELECT 1 AS id) TO '{{ workingDir }}/file1.csv' (HEADER, DELIMITER ',');
                COPY (SELECT 2 AS id) TO '{{ workingDir }}/file2.csv' (HEADER, DELIMITER ',');
                """))
            .build();

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> task.run(runContext)
        );
        assertThat(exception.getMessage(), containsString("Auto-capture exceeded maximum file count limit of 1 (found 2 files)"));
    }

    @Test
    void maxCapturedBytesExceededThrowsException() {
        RunContext runContext = runContextFactory.of(Map.of());

        Query task = Query.builder()
            .maxCapturedBytes(Property.ofValue(5L))
            .sql(Property.ofExpression("COPY (SELECT 'some large content' AS id) TO '{{ workingDir }}/file.csv' (HEADER, DELIMITER ',');"))
            .build();

        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> task.run(runContext)
        );
        assertThat(exception.getMessage(), containsString("Auto-capture exceeded maximum total size limit of 5 bytes"));
    }
}
