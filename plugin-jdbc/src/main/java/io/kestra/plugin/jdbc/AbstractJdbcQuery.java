package io.kestra.plugin.jdbc;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.net.URI;
import java.sql.*;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.models.executions.metrics.Counter;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.FileSerde;

import lombok.*;
import lombok.experimental.SuperBuilder;

import static io.kestra.plugin.jdbc.SqlSplitter.getQueries;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractJdbcQuery extends AbstractJdbcBaseQuery implements RunnableTask<AbstractJdbcQuery.Output> {
    // will be used when killing
    @Getter(AccessLevel.NONE)
    private transient volatile Statement runningStatement;

    @Getter(AccessLevel.NONE)
    private transient volatile Connection runningConnection;

    protected void beforeExecute(RunContext runContext, Connection connection) throws Exception {
    }

    @Override
    public AbstractJdbcBaseQuery.Output run(RunContext runContext) throws Exception {
        Logger logger = runContext.logger();
        AbstractCellConverter cellConverter = getCellConverter(this.zoneId(runContext));

        Savepoint savepoint = null;
        boolean supportsTx = false;

        // Connection is closed explicitly in the finally block (instead of via try-with-resources) so that,
        // on failure, the rollback attempt below runs against a still-open connection. With try-with-resources,
        // the resource is closed as the try block exits, which happens BEFORE the catch clause runs, causing
        // strict drivers (e.g. DuckDB) to fail the rollback with "Connection was closed" and mask the real error.
        var conn = this.connection(runContext);
        try {
            this.runningConnection = conn;
            this.beforeExecute(runContext, conn);

            String rSql = runContext.render(this.sql).as(String.class, this.additionalVars).orElseThrow();
            FetchType fetchType = this.renderFetchType(runContext);
            long queriesAmount = countQueries(this.runningConnection, rSql);

            if (queriesAmount > 1) {
                throw new IllegalArgumentException(
                    "Query task support only a single SQL statement. Use the Queries task to run multiple statements."
                );
            }

            supportsTx = this.runningConnection.getMetaData().supportsTransactions();

            if (supportsTx) {
                conn.setAutoCommit(this.afterSQL == null);
                savepoint = (this.afterSQL != null) ? initializeSavepoint(conn) : null;
            }

            Output.OutputBuilder<?, ?> output = AbstractJdbcBaseQuery.Output.builder();
            long size = 0L;
            Long rowsAffected = null;
            Long bytes = null;
            URI columnStatsUri = null;
            var warnings = 0;
            var durationNanos = 0L;
            var startedAt = System.nanoTime();

            var span = TraceUtils.startSpan(runContext, this.getClass(), "execute", () -> TraceUtils.from(conn, rSql, this.sqlSyntax()));
            try (Statement stmt = this.getParameters() == null ? this.createStatement(this.runningConnection) : this.prepareStatement(runContext, this.runningConnection, rSql)) {
                this.runningStatement = stmt;

                if (fetchType == FetchType.STORE) {
                    stmt.setFetchSize(this.getFetchSize(runContext));
                }

                logger.debug("Starting query: {}", rSql);

                var collector = columnStatsCollector(runContext, fetchType);

                boolean isResult = switch (stmt) {
                    case PreparedStatement preparedStatement -> {
                        if (this.getParameters() == null) { // Null check for DuckDB which always use PreparedStatement
                            yield preparedStatement.execute(rSql);
                        }
                        yield preparedStatement.execute();
                    }
                    case Statement statement -> statement.execute(rSql);
                };

                output.queryId(afterStatementExecute(runContext, stmt, isResult));

                if (isResult) {
                    try (ResultSet rs = stmt.getResultSet()) {
                        // Populate result from result set
                        switch (fetchType) {
                            case NONE -> discardResultSet(rs);
                            case FETCH_ONE -> {
                                var result = fetchResult(rs, cellConverter, conn);
                                size = result == null ? 0L : 1L;
                                output
                                    .row(result)
                                    .size(size);
                            }
                            case STORE -> {
                                File tempFile = runContext.workingDir().createTempFile(".ion").toFile();
                                try (var fileOutput = new BufferedOutputStream(new FileOutputStream(tempFile), FileSerde.BUFFER_SIZE)) {
                                    size = fetchToFile(stmt, rs, fileOutput, cellConverter, conn, collector);
                                }
                                bytes = tempFile.length();
                                output
                                    .uri(runContext.storage().putFile(tempFile))
                                    .size(size);
                            }
                            case FETCH -> {
                                List<Map<String, Object>> maps = new ArrayList<>();
                                size = fetchResults(stmt, rs, maps, cellConverter, conn, collector);
                                output
                                    .rows(maps)
                                    .size(size);
                            }
                        }
                    }
                    if (collector != null) {
                        columnStatsUri = JdbcExecutionSupport.storeIon(runContext, collector.results());
                    }
                } else {
                    rowsAffected = JdbcExecutionSupport.updateCount(stmt);
                }

                durationNanos = System.nanoTime() - startedAt;
                warnings = JdbcExecutionSupport.countWarnings(stmt);
            } finally {
                span.end();
            }

            executeAfterSQL(runContext, conn, logger, supportsTx);

            runContext.metric(Counter.of("fetch.size", size, this.tags(runContext)));

            JdbcAssets.emit(runContext, getAssets(), conn, rSql, rowsAffected, this.sqlSyntax());

            if (!this.skipExecutionDetails) {
                var statement = renderOutputStatement(runContext) ? JdbcExecutionSupport.maskedStatement(runContext, secretTemplate(), rSql) : null;
                var details = JdbcExecutionSupport.details(
                    runContext, JdbcExecutionSupport.tables(conn, List.of(rSql), this.sqlSyntax()), statement, rowsAffected, bytes, durationNanos, warnings, columnStatsUri,
                    this.tags(runContext)
                );
                AbstractJdbcBaseQuery.Output.applyDetails(output, details);
            }

            return output.build();
        } catch (Exception e) {
            if (supportsTx && this.afterSQL != null) {
                rollbackIfTransactional(this.runningConnection, savepoint);
            }
            throw e;
        } finally {
            this.runningConnection = null;
            closeConnection(runContext, conn);
        }
    }

    private long countQueries(Connection connection, String rSql) {
        if (supportsMultiStatements(connection)) {
            return 1;
        }

        return Arrays.stream(getQueries(rSql))
            .filter(s -> !s.isBlank())
            .filter(s -> !s.toLowerCase().startsWith("set file_search_path"))
            .count();
    }

    private void executeAfterSQL(RunContext runContext, Connection conn, Logger logger, boolean supportsTx) throws IllegalVariableEvaluationException, SQLException {
        // Execute afterSQL if present
        if (this.afterSQL != null) {
            String rAfterSQL = runContext.render(this.afterSQL).as(String.class, this.additionalVars).orElseThrow();

            long afterSQLStatements = Arrays.stream(getQueries(rAfterSQL))
                .map(String::trim)
                .filter(s -> !s.isEmpty() && !s.toLowerCase().startsWith("set file_search_path"))
                .count();

            if (afterSQLStatements > 1) {
                throw new IllegalArgumentException(
                    "Query task afterSQL supports only a single SQL statement. Use the Queries task to run multiple statements."
                );
            }

            if (afterSQLStatements == 1) {
                var span = TraceUtils.startSpan(
                    runContext, this.getClass(), "afterExecute",
                    () -> TraceUtils.from(conn, rAfterSQL, this.sqlSyntax())
                );
                try (Statement afterStmt = this.getParameters() == null ? this.createStatement(this.runningConnection) : this.prepareStatement(runContext, this.runningConnection, rAfterSQL)) {
                    logger.debug("Executing afterSQL: {}", rAfterSQL);

                    switch (afterStmt) {
                        case PreparedStatement preparedStatement -> {
                            // Null check for DuckDB which always use PreparedStatement
                            if (this.getParameters() == null) {
                                preparedStatement.execute(rAfterSQL);
                            } else {
                                preparedStatement.execute();
                            }
                        }
                        case Statement statement -> statement.execute(rAfterSQL);
                    }
                } finally {
                    span.end();
                }

                // Commit if transaction was used
                if (supportsTx) {
                    conn.commit();
                }
            }
        }
    }

    @Override
    public void kill() {
        super.kill(this.runningStatement);
        super.kill(this.runningConnection);
    }

    private static Savepoint initializeSavepoint(final Connection conn) {
        try {
            return conn.setSavepoint();
        } catch (SQLException e) {
            // Savepoint not supported by this driver
            return null;
        }
    }

    private static void rollbackIfTransactional(final Connection connection,
        final Savepoint savepoint) throws SQLException {
        if (connection != null) {
            if (savepoint != null) {
                connection.rollback(savepoint);
                return;
            }
            connection.rollback();
        }
    }
}
