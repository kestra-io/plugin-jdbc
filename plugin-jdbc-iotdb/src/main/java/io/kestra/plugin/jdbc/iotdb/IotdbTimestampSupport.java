package io.kestra.plugin.jdbc.iotdb;

import org.apache.iotdb.jdbc.IoTDBConnection;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;

final class IotdbTimestampSupport {
    private static final int MILLISECOND_FACTOR = 1_000;

    private IotdbTimestampSupport() {
    }

    /**
     * Converts a timestamp parameter to the unit used by the connected IoTDB server. The table-model
     * JDBC driver sends {@link Timestamp#getTime()} verbatim, while IoTDB may store milliseconds,
     * microseconds, or nanoseconds.
     */
    static Object adaptParameterValue(Connection connection, Object value, ZoneId zoneId) throws SQLException {
        if (!(connection instanceof IoTDBConnection iotdb)) {
            return value;
        }

        Instant instant = toInstant(value, zoneId);
        if (instant == null) {
            return value;
        }

        int factor = "table".equalsIgnoreCase(iotdb.getSqlDialect())
            ? iotdb.getTimeFactor()
            : MILLISECOND_FACTOR;
        if (factor != MILLISECOND_FACTOR && factor != 1_000_000 && factor != 1_000_000_000) {
            throw new SQLException("IoTDB returned an unsupported timestamp precision.");
        }

        try {
            long units = Math.addExact(
                Math.multiplyExact(instant.getEpochSecond(), (long) factor),
                instant.getNano() / (1_000_000_000L / factor)
            );
            return new Timestamp(units);
        } catch (ArithmeticException e) {
            throw new SQLException("The timestamp value is outside the range supported by IoTDB.", e);
        }
    }

    private static Instant toInstant(Object value, ZoneId zoneId) {
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant();
        }
        if (value instanceof Instant instant) {
            return instant;
        }
        if (value instanceof ZonedDateTime dateTime) {
            return dateTime.toInstant();
        }
        if (value instanceof OffsetDateTime dateTime) {
            return dateTime.toInstant();
        }
        if (value instanceof LocalDateTime dateTime) {
            return dateTime.atZone(zoneId != null ? zoneId : ZoneId.systemDefault()).toInstant();
        }
        if (value instanceof java.util.Date date
            && !(value instanceof java.sql.Date)
            && !(value instanceof java.sql.Time)) {
            return date.toInstant();
        }
        return null;
    }
}
