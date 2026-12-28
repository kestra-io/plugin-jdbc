package io.kestra.plugin.jdbc.iotdb;

import org.junit.jupiter.api.Test;

import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.time.LocalDate;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class IotdbCellConverterTest {
    private final IotdbCellConverter converter = new IotdbCellConverter(ZoneId.of("UTC"));

    @Test
    void shouldConvertDateToLocalDate() throws Exception {
        var resultSet = mock(ResultSet.class);
        var metadata = mock(ResultSetMetaData.class);
        var expected = LocalDate.of(2026, 1, 2);

        when(resultSet.getObject(1)).thenReturn("2026-01-02");
        when(resultSet.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnTypeName(1)).thenReturn("DATE");
        when(resultSet.getDate(1)).thenReturn(Date.valueOf(expected));

        assertEquals(expected, converter.convertCell(1, resultSet, null));
    }

    @Test
    void shouldConvertBlobToBytes() throws Exception {
        var resultSet = mock(ResultSet.class);
        var metadata = mock(ResultSetMetaData.class);
        var expected = new byte[] { 1, 2, 3 };

        when(resultSet.getObject(1)).thenReturn("blob description");
        when(resultSet.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnTypeName(1)).thenReturn("BLOB");
        when(resultSet.getBytes(1)).thenReturn(expected);

        assertArrayEquals(expected, (byte[]) converter.convertCell(1, resultSet, null));
    }

    @Test
    void shouldPreserveNullValues() throws Exception {
        var resultSet = mock(ResultSet.class);
        when(resultSet.getObject(1)).thenReturn(null);

        assertNull(converter.convertCell(1, resultSet, null));
    }
}
