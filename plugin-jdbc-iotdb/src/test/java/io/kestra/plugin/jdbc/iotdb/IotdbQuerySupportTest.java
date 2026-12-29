package io.kestra.plugin.jdbc.iotdb;

import org.junit.jupiter.api.Test;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class IotdbQuerySupportTest {
    @Test
    void shouldUseExecuteQueryForSelect() throws Exception {
        var statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenReturn(mock(ResultSet.class));

        assertTrue(IotdbQuerySupport.executePreparedStatement(statement, "SELECT note FROM readings"));

        verify(statement).executeQuery();
        verify(statement, never()).execute();
    }

    @Test
    void shouldUseExecuteQueryForCteSelect() throws Exception {
        var statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenReturn(mock(ResultSet.class));

        assertTrue(IotdbQuerySupport.executePreparedStatement(
            statement,
            "WITH recent AS (SELECT 1 AS id) SELECT id FROM recent"
        ));

        verify(statement).executeQuery();
        verify(statement, never()).execute();
    }

    @Test
    void shouldUseExecuteForDml() throws Exception {
        var statement = mock(PreparedStatement.class);
        when(statement.execute()).thenReturn(false);

        assertFalse(IotdbQuerySupport.executePreparedStatement(
            statement,
            "INSERT INTO readings (time, device) VALUES (1, 'dev-1')"
        ));

        verify(statement).execute();
        verify(statement, never()).executeQuery();
    }

    @Test
    void shouldFailClearlyWhenSelectReturnsNoResultSet() throws Exception {
        var statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenReturn(null);

        var exception = assertThrows(
            SQLException.class,
            () -> IotdbQuerySupport.executePreparedStatement(statement, "SELECT note FROM readings")
        );

        assertTrue(exception.getMessage().contains("no result set"));
    }
}
