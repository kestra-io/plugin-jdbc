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
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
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
            return ps;
        }

        Object timestampValue = IotdbTimestampSupport.adaptParameterValue(connection, value, zoneId);
        if (timestampValue instanceof Timestamp timestamp) {
            ps.setTimestamp(index, timestamp);
        } else if (timestampValue instanceof String string) {
            ps.setString(index, string);
        } else if (timestampValue instanceof Boolean bool) {
            ps.setBoolean(index, bool);
        } else if (timestampValue instanceof Byte || timestampValue instanceof Short || timestampValue instanceof Integer) {
            ps.setInt(index, ((Number) timestampValue).intValue());
        } else if (timestampValue instanceof Long number) {
            ps.setLong(index, number);
        } else if (timestampValue instanceof BigInteger number) {
            ps.setLong(index, number.longValueExact());
        } else if (timestampValue instanceof Float number) {
            ps.setFloat(index, number);
        } else if (timestampValue instanceof Double number) {
            ps.setDouble(index, number);
        } else if (timestampValue instanceof BigDecimal number) {
            ps.setDouble(index, number.doubleValue());
        } else if (timestampValue instanceof byte[] bytes) {
            ps.setBytes(index, bytes);
        } else if (timestampValue instanceof Date date) {
            ps.setDate(index, date);
        } else if (timestampValue instanceof Time time) {
            ps.setTime(index, time);
        } else if (timestampValue instanceof LocalDate date) {
            ps.setDate(index, Date.valueOf(date));
        } else if (timestampValue instanceof LocalTime time) {
            ps.setTime(index, Time.valueOf(time));
        } else if (timestampValue instanceof UUID uuid) {
            ps.setString(index, uuid.toString());
        } else if (timestampValue instanceof Character character) {
            ps.setString(index, character.toString());
        } else {
            throw new IllegalArgumentException(
                "Unsupported value type '%s' for parameter %d. Use an IoTDB-compatible value type.".formatted(
                    timestampValue.getClass().getName(),
                    index
                )
            );
        }
        return ps;
    }
}
