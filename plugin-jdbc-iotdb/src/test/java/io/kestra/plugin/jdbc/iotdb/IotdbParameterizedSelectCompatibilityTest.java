package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

@KestraTest
class IotdbParameterizedSelectCompatibilityTest {
    private static final String DATABASE = "iotdb_it_parameterized";
    private static final String READINGS = "readings";
    private static final String PARAMETERIZED_SELECT =
        "SELECT note FROM " + READINGS + " WHERE device = :device ORDER BY time";

    @Inject
    private RunContextFactory runContextFactory;

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "apache/iotdb:2.0.10-standalone",
        "apache/iotdb:2.0.12-standalone"
    })
    void shouldExecuteParameterizedSelects(String image) throws Exception {
        var container = IotdbTestContainer.create(image);
        try {
            container.start();
            setUp(container);

            assertQuery(container);
            assertQueries(container);
            assertTrigger(container);
        } finally {
            container.stop();
        }
    }

    private void assertQuery(GenericContainer<?> container) throws Exception {
        var output = Query.builder()
            .url(Property.ofValue(tableUrl(container)))
            .username(Property.ofValue(IotdbTestContainer.USERNAME))
            .password(Property.ofValue(IotdbTestContainer.PASSWORD))
            .sql(Property.ofValue(PARAMETERIZED_SELECT))
            .parameters(Property.ofValue(Map.of("device", "dev-1")))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getSize(), is(2L));
        assertThat(output.getRows(), hasSize(2));
        assertThat(output.getRows().get(0).get("note"), is("first"));
    }

    private void assertQueries(GenericContainer<?> container) throws Exception {
        var output = Queries.builder()
            .url(Property.ofValue(tableUrl(container)))
            .username(Property.ofValue(IotdbTestContainer.USERNAME))
            .password(Property.ofValue(IotdbTestContainer.PASSWORD))
            .sql(Property.ofValue(
                "SELECT note FROM " + READINGS + " WHERE device = :device ORDER BY time; "
                    + "SELECT temperature FROM " + READINGS + " WHERE device = :device ORDER BY time"
            ))
            .parameters(Property.ofValue(Map.of("device", "dev-1")))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build()
            .run(runContextFactory.of());

        assertThat(output.getStatementCount(), is(2L));
        assertThat(output.getOutputs(), hasSize(2));
        assertThat(output.getOutputs().get(0).getRows(), hasSize(2));
        assertThat(output.getOutputs().get(1).getRows(), hasSize(2));
    }

    private void assertTrigger(GenericContainer<?> container) throws Exception {
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .url(Property.ofValue(tableUrl(container)))
            .username(Property.ofValue(IotdbTestContainer.USERNAME))
            .password(Property.ofValue(IotdbTestContainer.PASSWORD))
            .sql(Property.ofValue(PARAMETERIZED_SELECT))
            .parameters(Property.ofValue(Map.of("device", "dev-1")))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        var output = trigger.runQuery(runContextFactory.of());

        assertThat(output.getSize(), is(2L));
        assertThat(output.getRows(), hasSize(2));
    }

    private static void setUp(GenericContainer<?> container) throws Exception {
        Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");

        execute(tableServerUrl(container), "CREATE DATABASE " + DATABASE);
        execute(
            tableUrl(container),
            "CREATE TABLE " + READINGS + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD, note STRING FIELD)",
            "INSERT INTO " + READINGS + " (time, device, temperature, note) VALUES "
                + "('2026-01-02 00:00:00', 'dev-1', 21.5, 'first'), "
                + "('2026-01-02 00:01:00', 'dev-1', 22.0, 'second')"
        );
    }

    private static String tableServerUrl(GenericContainer<?> container) {
        return IotdbTestContainer.baseUrl(container) + "/?sql_dialect=table";
    }

    private static String tableUrl(GenericContainer<?> container) {
        return IotdbTestContainer.baseUrl(container) + "/" + DATABASE + "?sql_dialect=table";
    }

    private static void execute(String url, String... statements) throws Exception {
        try (Connection connection = DriverManager.getConnection(
            url,
            IotdbTestContainer.USERNAME,
            IotdbTestContainer.PASSWORD
        ); Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }
}
