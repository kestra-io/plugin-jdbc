package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.plugin.jdbc.AbstractJdbcQueries;
import io.kestra.plugin.jdbc.AbstractJdbcQuery;
import jakarta.inject.Inject;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

@KestraTest
@Testcontainers
class IotdbIntegrationTest {
    private static final String USERNAME = "root";
    private static final String PASSWORD = "root";
    private static final int RPC_PORT = 6667;
    private static final String TABLE_DATABASE = "iotdb_it";
    private static final String TREE_DATABASE = "root.iotdb_it_tree";
    private static final String READINGS = "readings";
    private static final String WRITES = "writes";
    private static final String PARAMETERIZED_WRITES = "parameterized_writes";
    private static final String CONTAINER_MEMORY = "768M";

    @Container
    private static final GenericContainer<?> IOTDB =
        new GenericContainer<>(DockerImageName.parse("apache/iotdb:2.0.12-standalone"))
            .withExposedPorts(RPC_PORT)
            .withCommand("bash", "-c", containerStartupCommand())
            .waitingFor(new WaitAllStrategy()
                .withStrategy(Wait.forLogMessage(".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                .withStrategy(Wait.forListeningPort())
                .withStartupTimeout(Duration.ofMinutes(5)))
            .withStartupAttempts(1);

    @Inject
    private RunContextFactory runContextFactory;

    @BeforeAll
    static void setUpData() throws Exception {
        Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");

        execute(tableServerUrl(), "CREATE DATABASE " + TABLE_DATABASE);
        execute(
            tableUrl(),
            "CREATE TABLE " + READINGS + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD, note STRING FIELD)",
            "CREATE TABLE " + WRITES + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD, note STRING FIELD)",
            "CREATE TABLE " + PARAMETERIZED_WRITES + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD, note STRING FIELD)",
            "INSERT INTO " + READINGS + " (time, device, temperature, note) VALUES "
                + "('2026-01-02 00:00:00', 'dev-1', 21.5, 'first'), "
                + "('2026-01-02 00:01:00', 'dev-1', 22.0, 'second')"
        );
        execute(
            treeUrl(),
            "CREATE DATABASE " + TREE_DATABASE,
            "CREATE TIMESERIES " + TREE_DATABASE + ".device.temperature WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
            "INSERT INTO " + TREE_DATABASE + ".device(time, temperature) VALUES (1767225600000, 21.5)"
        );
    }

    @Test
    void shouldFetchTableRows() throws Exception {
        var output = query(FetchType.FETCH);

        assertThat(output.getSize(), is(2L));
        assertThat(output.getRows(), hasSize(2));
        assertThat(output.getRows().get(0).get("device"), is("dev-1"));
        assertThat(((Number) output.getRows().get(0).get("temperature")).doubleValue(), is(21.5d));
        assertThat(output.getRows().get(0).get("note"), is("first"));
    }

    @Test
    void shouldFetchOneTableRow() throws Exception {
        var output = query(FetchType.FETCH_ONE);

        assertThat(output.getRow(), notNullValue());
        assertThat(output.getSize(), is(1L));
    }

    @Test
    void shouldStoreTableRows() throws Exception {
        var output = query(FetchType.STORE);

        assertThat(output.getUri(), notNullValue());
        assertThat(output.getSize(), is(2L));
    }

    @Test
    void shouldExecuteMultipleTableStatements() throws Exception {
        var task = Queries.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue(
                "SELECT device FROM " + READINGS + " WHERE device = 'dev-1'; "
                    + "SELECT device FROM " + READINGS + " WHERE device = 'dev-1'"
            ))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        AbstractJdbcQueries.MultiQueryOutput output = task.run(runContextFactory.of());

        assertThat(output.getStatementCount(), is(2L));
        assertThat(output.getOutputs(), hasSize(2));
        assertThat(output.getOutputs().get(0).getRows(), hasSize(2));
        assertThat(output.getOutputs().get(1).getRows(), hasSize(2));
    }

    @Test
    void shouldInsertThroughQuery() throws Exception {
        var insert = Query.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue(
                "INSERT INTO " + WRITES + " (time, device, temperature, note) VALUES "
                    + "('2026-01-02 00:02:00', 'dev-2', 23.5, 'added')"
            ))
            .fetchType(Property.ofValue(FetchType.NONE))
            .build();
        insert.run(runContextFactory.of());

        var selected = Query.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue("SELECT device, temperature, note FROM " + WRITES))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build()
            .run(runContextFactory.of());

        assertThat(selected.getSize(), is(1L));
        assertThat(selected.getRows(), hasSize(1));
        assertThat(selected.getRows().get(0).get("device"), is("dev-2"));
        assertThat(((Number) selected.getRows().get(0).get("temperature")).doubleValue(), is(23.5d));
    }

    @Test
    void shouldBindQueryParameters() throws Exception {
        var insert = Query.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue(
                "INSERT INTO " + PARAMETERIZED_WRITES + " (time, device, temperature, note) VALUES "
                    + "('2026-01-02 00:03:00', :device, :temperature, 'parameterized')"
            ))
            .parameters(Property.ofValue(Map.of("device", "dev-3", "temperature", 24.5)))
            .fetchType(Property.ofValue(FetchType.NONE))
            .build();
        insert.run(runContextFactory.of());

        var selected = Query.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue("SELECT device, temperature FROM " + PARAMETERIZED_WRITES))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build()
            .run(runContextFactory.of());

        assertThat(selected.getRows(), hasSize(1));
        assertThat(selected.getRows().get(0).get("device"), is("dev-3"));
        assertThat(((Number) selected.getRows().get(0).get("temperature")).doubleValue(), is(24.5d));
    }

    @Test
    void shouldFetchTreeModelRows() throws Exception {
        var output = Query.builder()
            .url(Property.ofValue(treeUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue("SELECT temperature FROM " + TREE_DATABASE + ".device"))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getSize(), is(1L));
        assertThat(output.getRows(), hasSize(1));
        assertThat(output.getRows().get(0).values(), hasItem(21.5d));
    }

    @Test
    void shouldRunTriggerQuery() throws Exception {
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue("SELECT note FROM " + READINGS + " ORDER BY time"))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        AbstractJdbcQuery.Output output = trigger.runQuery(runContextFactory.of());

        assertThat(output.getSize(), is(2L));
        assertThat(output.getRows(), hasSize(2));
    }

    private AbstractJdbcQuery.Output query(FetchType fetchType) throws Exception {
        return Query.builder()
            .url(Property.ofValue(tableUrl()))
            .username(Property.ofValue(USERNAME))
            .password(Property.ofValue(PASSWORD))
            .sql(Property.ofValue("SELECT time, device, temperature, note FROM " + READINGS + " ORDER BY time"))
            .fetchType(Property.ofValue(fetchType))
            .timeZoneId(Property.ofValue("UTC"))
            .build()
            .run(runContextFactory.of());
    }

    private static String tableServerUrl() {
        return baseUrl() + "/?sql_dialect=table";
    }

    private static String tableUrl() {
        return baseUrl() + "/" + TABLE_DATABASE + "?sql_dialect=table";
    }

    private static String treeUrl() {
        return baseUrl() + "/";
    }

    private static String baseUrl() {
        return "jdbc:iotdb://" + IOTDB.getHost() + ":" + IOTDB.getMappedPort(RPC_PORT);
    }

    private static void execute(String url, String... statements) throws Exception {
        try (Connection connection = DriverManager.getConnection(url, USERNAME, PASSWORD);
             Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }

    // The image pins MEMORY_SIZE and binds RPC to localhost by default; the command rewrites both before start.
    private static String containerStartupCommand() {
        return "set -e; "
            + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
            + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
            + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
            + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
            + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
            + "exec /iotdb/sbin/entrypoint.sh all";
    }
}
