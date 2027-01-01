package io.kestra.plugin.jdbc.iotdb;

import io.kestra.plugin.jdbc.AbstractCellConverter;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneId;
import java.util.Locale;

public class IotdbCellConverter extends AbstractCellConverter {
    public IotdbCellConverter(ZoneId zoneId) {
        super(zoneId);
    }

    @Override
    public Object convertCell(int columnIndex, ResultSet rs, Connection connection) throws SQLException {
        Object data = rs.getObject(columnIndex);
        if (data == null) {
            return null;
        }

        String columnType = rs.getMetaData().getColumnTypeName(columnIndex);
        if (columnType == null) {
            return super.convert(columnIndex, rs);
        }

        return switch (columnType.toUpperCase(Locale.ROOT)) {
            case "DATE" -> rs.getDate(columnIndex).toLocalDate();
            case "BLOB" -> rs.getBytes(columnIndex);
            default -> super.convert(columnIndex, rs);
        };
    }
}
