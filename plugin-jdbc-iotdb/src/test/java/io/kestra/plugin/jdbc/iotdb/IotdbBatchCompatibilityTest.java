package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;

import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;

import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;

@KestraTest
class IotdbBatchCompatibilityTest {
    private static final String DATABASE = "iotdb_batch_it";
    private static final String SOURCE = "batch_source";
    private static final String TARGET = "batch_target";
    private static final long BASE_TIME = 1767225600000L;

    @Inject
    private RunContextFactory runContextFactory;

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "apache/iotdb:2.0.10-standalone",
        "apache/iotdb:2.0.12-standalone"
    })
    void shouldBatchInsertTypedRows(String image) throws Exception {
        var container = IotdbTestContainer.create(image);
        try {
            container.start();
            setUp(container);
            var runContext = runContextFactory.of();

            var stored = Query.builder()
                .url(Property.ofValue(tableUrl(container)))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .sql(Property.ofValue(
                    "SELECT time, device, flag, n, total, ratio, temperature, note, day, raw"
                        + " FROM " + SOURCE + " ORDER BY time"
                ))
                .fetchType(Property.ofValue(FetchType.STORE))
                .timeZoneId(Property.ofValue("UTC"))
                .build()
                .run(runContext);

            var output = Batch.builder()
                .url(Property.ofValue(tableUrl(container)))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .from(Property.ofValue(stored.getUri().toString()))
                .sql(Property.ofValue(
                    "INSERT INTO " + TARGET
                        + " (time, device, flag, n, total, ratio, temperature, note, day, raw)"
                        + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                ))
                .columns(Property.ofValue(List.of(
                    "time", "device", "flag", "n", "total", "ratio", "temperature", "note", "day", "raw"
                )))
                .chunk(Property.ofValue(2))
                .build()
                .run(runContext);

            assertThat(output.getRowCount(), is(3L));
            assertThat(output.getRowsAffected(), is(3L));

            var target = Query.builder()
                .url(Property.ofValue(tableUrl(container)))
                .username(Property.ofValue(IotdbTestContainer.USERNAME))
                .password(Property.ofValue(IotdbTestContainer.PASSWORD))
                .sql(Property.ofValue(
                    "SELECT time, device, flag, n, total, ratio, temperature, note, day, raw"
                        + " FROM " + TARGET + " ORDER BY time"
                ))
                .fetchType(Property.ofValue(FetchType.FETCH))
                .timeZoneId(Property.ofValue("UTC"))
                .build()
                .run(runContext);

            assertThat(target.getRows(), hasSize(3));
            var first = target.getRows().get(0);
            assertThat(first.get("time"), notNullValue());
            assertThat(first.get("device"), is("dev-1"));
            assertThat(first.get("flag"), is(true));
            assertThat(((Number) first.get("n")).intValue(), is(1));
            assertThat(((Number) first.get("total")).longValue(), is(9_000_000_000L));
            assertThat(((Number) first.get("ratio")).floatValue(), is(1.25f));
            assertThat(((Number) first.get("temperature")).doubleValue(), is(21.5d));
            assertThat(first.get("note"), is("first"));
            assertThat(first.get("day"), is(LocalDate.of(2026, 1, 2)));
            assertArrayEquals(new byte[] { 1, 2, 3 }, (byte[]) first.get("raw"));
            assertThat(target.getRows().get(2).get("day"), nullValue());
            assertThat(target.getRows().get(2).get("raw"), nullValue());
        } finally {
            container.stop();
        }
    }

    private static void setUp(GenericContainer<?> container) throws Exception {
        Class.forName("org.apache.iotdb.jdbc.IoTDBDriver");
        execute(tableServerUrl(container), "CREATE DATABASE " + DATABASE);
        execute(
            tableUrl(container),
            "CREATE TABLE " + SOURCE + " (time TIMESTAMP TIME, device STRING TAG, flag BOOLEAN FIELD,"
                + " n INT32 FIELD, total INT64 FIELD, ratio FLOAT FIELD, temperature DOUBLE FIELD, note STRING FIELD,"
                + " day DATE FIELD, raw BLOB FIELD)",
            "CREATE TABLE " + TARGET + " (time TIMESTAMP TIME, device STRING TAG, flag BOOLEAN FIELD,"
                + " n INT32 FIELD, total INT64 FIELD, ratio FLOAT FIELD, temperature DOUBLE FIELD, note STRING FIELD,"
                + " day DATE FIELD, raw BLOB FIELD)"
        );

        try (Connection connection = DriverManager.getConnection(
            tableUrl(container),
            IotdbTestContainer.USERNAME,
            IotdbTestContainer.PASSWORD
        ); PreparedStatement statement = connection.prepareStatement(
            "INSERT INTO " + SOURCE + " (time, device, flag, n, total, ratio, temperature, note, day, raw)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )) {
            insert(statement, 0, "dev-1", true, 1, 9_000_000_000L, 1.25f, 21.5d, "first",
                LocalDate.of(2026, 1, 2), new byte[] { 1, 2, 3 });
            insert(statement, 1, "dev-1", false, 2, 9_000_000_001L, 2.5f, 22.0d, "second",
                LocalDate.of(2026, 1, 3), new byte[] { 4, 5, 6 });
            insert(statement, 2, "dev-2", true, 3, 9_000_000_002L, 3.75f, 23.5d, "third",
                null, null);
        }
    }

    private static void insert(
        PreparedStatement statement,
        int row,
        String device,
        boolean flag,
        int n,
        long total,
        float ratio,
        double temperature,
        String note,
        LocalDate day,
        byte[] raw
    ) throws Exception {
        statement.setTimestamp(1, new Timestamp(BASE_TIME + row * 60_000L));
        statement.setString(2, device);
        statement.setBoolean(3, flag);
        statement.setInt(4, n);
        statement.setLong(5, total);
        statement.setFloat(6, ratio);
        statement.setDouble(7, temperature);
        statement.setString(8, note);
        if (day == null) {
            statement.setNull(9, Types.DATE);
        } else {
            statement.setDate(9, Date.valueOf(day));
        }
        if (raw == null) {
            statement.setNull(10, Types.BLOB);
        } else {
            statement.setBytes(10, raw);
        }
        statement.execute();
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
