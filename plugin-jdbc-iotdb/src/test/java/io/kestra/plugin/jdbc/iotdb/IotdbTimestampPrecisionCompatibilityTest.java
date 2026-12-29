package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.testcontainers.containers.GenericContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

@KestraTest
class IotdbTimestampPrecisionCompatibilityTest {
    private static final String DATABASE = "iotdb_precision_it";
    private static final String SOURCE = "precision_source";
    private static final String TARGET = "precision_target";
    private static final String QUERY_TABLE = "precision_query";

    @Inject
    private RunContextFactory runContextFactory;

    @ParameterizedTest(name = "{0} with timestamp_precision={1}")
    @CsvSource({
        "apache/iotdb:2.0.10-standalone, us",
        "apache/iotdb:2.0.10-standalone, ns",
        "apache/iotdb:2.0.12-standalone, us",
        "apache/iotdb:2.0.12-standalone, ns"
    })
    void shouldAdaptTimestampParametersToServerPrecision(String image, String precision) throws Exception {
        var container = IotdbTestContainer.create(image, precision);
        try {
            container.start();
            setUp(container);
            var runContext = runContextFactory.of();
            var url = tableUrl(container);

            var source = query(url, "SELECT time, device, temperature FROM " + SOURCE + " ORDER BY time", FetchType.FETCH)
                .run(runContext);
            assertThat(source.getRows(), hasSize(2));
            var expected = instantOf(source.getRows().get(0).get("time"));
            var timestampParameter = Timestamp.from(expected);

            var stored = query(url, "SELECT time, device, temperature FROM " + SOURCE + " ORDER BY time", FetchType.STORE)
                .run(runContext);
            var batch = Batch.builder()
                .url(Property.ofValue(url))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .from(Property.ofValue(stored.getUri().toString()))
                .sql(Property.ofValue("INSERT INTO " + TARGET + " (time, device, temperature) VALUES (?, ?, ?)"))
                .columns(Property.ofValue(List.of("time", "device", "temperature")))
                .build()
                .run(runContext);

            assertThat(batch.getRowCount(), is(2L));
            assertThat(batch.getRowsAffected(), is(2L));

            var target = query(url, "SELECT time, device, temperature FROM " + TARGET + " ORDER BY time", FetchType.FETCH)
                .run(runContext);
            assertThat(target.getRows(), hasSize(2));
            assertThat(instantOf(target.getRows().get(0).get("time")), is(expected));

            Query.builder()
                .url(Property.ofValue(url))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .sql(Property.ofValue(
                    "INSERT INTO " + QUERY_TABLE + " (time, device, temperature) VALUES (:time, :device, :temperature)"
                ))
                .parameters(Property.ofValue(Map.of(
                    "time", timestampParameter,
                    "device", "query-dev",
                    "temperature", 25.0
                )))
                .fetchType(Property.ofValue(FetchType.NONE))
                .build()
                .run(runContext);

            var inserted = query(
                url,
                "SELECT time, device, temperature FROM " + QUERY_TABLE + " WHERE device = 'query-dev'",
                FetchType.FETCH
            ).run(runContext);
            assertThat(inserted.getRows(), hasSize(1));
            assertThat(instantOf(inserted.getRows().get(0).get("time")), is(expected));
            assertThat(inserted.getRows().get(0).get("device"), is("query-dev"));

            var filtered = Query.builder()
                .url(Property.ofValue(url))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .sql(Property.ofValue(
                    "SELECT device FROM " + SOURCE + " WHERE time >= :since ORDER BY time"
                ))
                .parameters(Property.ofValue(Map.of("since", timestampParameter)))
                .fetchType(Property.ofValue(FetchType.FETCH))
                .build()
                .run(runContext);
            assertThat(filtered.getRows(), hasSize(2));

            var queries = Queries.builder()
                .url(Property.ofValue(url))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .sql(Property.ofValue(
                    "SELECT device FROM " + SOURCE + " WHERE time >= :since ORDER BY time; "
                        + "SELECT device FROM " + SOURCE + " WHERE time >= :since ORDER BY time"
                ))
                .parameters(Property.ofValue(Map.of("since", timestampParameter)))
                .fetchType(Property.ofValue(FetchType.FETCH))
                .build()
                .run(runContext);
            assertThat(queries.getStatementCount(), is(2L));
            assertThat(queries.getOutputs(), hasSize(2));
        } finally {
            container.stop();
        }
    }

    private Query query(String url, String sql, FetchType fetchType) {
        return Query.builder()
            .url(Property.ofValue(url))
            .username(Property.ofValue(IotdbTestContainer.USERNAME))
            .password(Property.ofValue(IotdbTestContainer.PASSWORD))
            .sql(Property.ofValue(sql))
            .fetchType(Property.ofValue(fetchType))
            .timeZoneId(Property.ofValue("UTC"))
            .build();
    }

    private static void setUp(GenericContainer<?> container) throws Exception {
        Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");
        execute(tableServerUrl(container), "CREATE DATABASE " + DATABASE);
        execute(
            tableUrl(container),
            "CREATE TABLE " + SOURCE + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD)",
            "CREATE TABLE " + TARGET + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD)",
            "CREATE TABLE " + QUERY_TABLE + " (time TIMESTAMP TIME, device STRING TAG, temperature DOUBLE FIELD)",
            "INSERT INTO " + SOURCE + " (time, device, temperature) VALUES "
                + "('2026-01-02 00:00:00', 'dev-1', 21.5), "
                + "('2026-01-02 00:01:00', 'dev-1', 22.0)"
        );
    }

    private static Instant instantOf(Object value) {
        if (value instanceof ZonedDateTime dateTime) {
            return dateTime.toInstant();
        }
        if (value instanceof Instant instant) {
            return instant;
        }
        if (value instanceof OffsetDateTime dateTime) {
            return dateTime.toInstant();
        }
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant();
        }
        throw new AssertionError("Unexpected timestamp value: " + value);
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
