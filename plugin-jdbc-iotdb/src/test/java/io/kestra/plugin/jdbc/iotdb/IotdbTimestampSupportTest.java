package io.kestra.plugin.jdbc.iotdb;

import org.apache.iotdb.jdbc.IoTDBConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class IotdbTimestampSupportTest {
    private static final ZoneId UTC = ZoneId.of("UTC");
    private static final Instant INSTANT = Instant.parse("2026-01-01T00:00:00.123456789Z");

    @ParameterizedTest
    @CsvSource({
        "1000, 1767225600123",
        "1000000, 1767225600123456",
        "1000000000, 1767225600123456789"
    })
    void shouldScaleTableTimestampsToServerUnits(int factor, long expected) throws Exception {
        var connection = connection("table", factor);
        var input = Timestamp.from(INSTANT);

        var adapted = (Timestamp) IotdbTimestampSupport.adaptParameterValue(connection, input, UTC);

        assertEquals(expected, adapted.getTime());
    }

    @Test
    void shouldNotScaleTreeModelTimestamps() throws Exception {
        var connection = connection("tree", 1_000_000);
        var input = Timestamp.from(INSTANT);

        var adapted = (Timestamp) IotdbTimestampSupport.adaptParameterValue(connection, input, UTC);

        assertEquals(input.getTime(), adapted.getTime());
    }

    @Test
    void shouldLeaveNonTimestampValuesUnchanged() throws Exception {
        var connection = connection("table", 1_000_000);

        assertEquals("value", IotdbTimestampSupport.adaptParameterValue(connection, "value", UTC));
    }

    private static IoTDBConnection connection(String dialect, int factor) {
        var connection = mock(IoTDBConnection.class);
        when(connection.getSqlDialect()).thenReturn(dialect);
        when(connection.getTimeFactor()).thenReturn(factor);
        return connection;
    }
}
