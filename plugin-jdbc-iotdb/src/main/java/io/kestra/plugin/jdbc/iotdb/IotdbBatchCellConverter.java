package io.kestra.plugin.jdbc.iotdb;

import io.kestra.plugin.jdbc.AbstractJdbcBatch;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.Date;
import java.sql.PreparedStatement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.UUID;

public class IotdbBatchCellConverter extends IotdbCellConverter {
    public IotdbBatchCellConverter(ZoneId zoneId) {
        super(zoneId);
    }

    @Override
    protected PreparedStatement addPreparedStatementValue(
        PreparedStatement ps,
        AbstractJdbcBatch.ParameterType parameterType,
        Object value,
        int index,
        Connection connection
    ) throws Exception {
        if (value == null) {
            Integer sqlType = parameterType.getType(index);
            ps.setNull(index, sqlType != null ? sqlType : Types.NULL);
        } else if (value instanceof String string) {
            ps.setString(index, string);
        } else if (value instanceof Boolean bool) {
            ps.setBoolean(index, bool);
        } else if (value instanceof Byte || value instanceof Short || value instanceof Integer) {
            ps.setInt(index, ((Number) value).intValue());
        } else if (value instanceof Long number) {
            ps.setLong(index, number);
        } else if (value instanceof BigInteger number) {
            ps.setLong(index, number.longValueExact());
        } else if (value instanceof Float number) {
            ps.setFloat(index, number);
        } else if (value instanceof Double number) {
            ps.setDouble(index, number);
        } else if (value instanceof BigDecimal number) {
            ps.setDouble(index, number.doubleValue());
        } else if (value instanceof byte[] bytes) {
            ps.setBytes(index, bytes);
        } else if (value instanceof Timestamp timestamp) {
            ps.setTimestamp(index, timestamp);
        } else if (value instanceof Date date) {
            ps.setDate(index, date);
        } else if (value instanceof Time time) {
            ps.setTime(index, time);
        } else if (value instanceof LocalDate date) {
            ps.setDate(index, Date.valueOf(date));
        } else if (value instanceof LocalTime time) {
            ps.setTime(index, Time.valueOf(time));
        } else if (value instanceof LocalDateTime dateTime) {
            ps.setTimestamp(index, Timestamp.valueOf(dateTime));
        } else if (value instanceof ZonedDateTime dateTime) {
            ps.setTimestamp(index, Timestamp.from(dateTime.toInstant()));
        } else if (value instanceof OffsetDateTime dateTime) {
            ps.setTimestamp(index, Timestamp.from(dateTime.toInstant()));
        } else if (value instanceof Instant instant) {
            ps.setTimestamp(index, Timestamp.from(instant));
        } else if (value instanceof java.util.Date date) {
            ps.setTimestamp(index, new Timestamp(date.getTime()));
        } else if (value instanceof UUID uuid) {
            ps.setString(index, uuid.toString());
        } else if (value instanceof Character character) {
            ps.setString(index, character.toString());
        } else {
            throw new IllegalArgumentException(
                "Unsupported value type '%s' for parameter %d. Use an IoTDB-compatible value type.".formatted(
                    value.getClass().getName(),
                    index
                )
            );
        }
        return ps;
    }
}
