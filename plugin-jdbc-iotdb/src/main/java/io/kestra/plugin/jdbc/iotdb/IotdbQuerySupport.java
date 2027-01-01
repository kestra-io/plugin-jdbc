package io.kestra.plugin.jdbc.iotdb;

import io.kestra.plugin.jdbc.SqlTableExtractor;

import java.sql.PreparedStatement;
import java.sql.SQLException;

final class IotdbQuerySupport {
    private IotdbQuerySupport() {
    }

    static boolean executePreparedStatement(PreparedStatement statement, String sql) throws SQLException {
        if (!"SELECT".equals(SqlTableExtractor.statementKind(sql))) {
            return statement.execute();
        }

        // IoTDB table-model PreparedStatement.execute() discards SELECT results; executeQuery() is required.
        if (statement.executeQuery() == null) {
            throw new SQLException("IoTDB returned no result set for the prepared query.");
        }
        return true;
    }
}
