package io.kestra.plugin.jdbc.duckdb;

import io.kestra.plugin.jdbc.SqlTokenizer;
import io.kestra.plugin.jdbc.SqlTokenizer.Token;
import io.kestra.plugin.jdbc.SqlTokenizer.TokenType;

import java.util.ArrayList;
import java.util.List;

/**
 * Splits SQL into statements on top-level semicolons, ignoring comments, literals and dollar-quoted bodies.
 */
final class DuckDbStatementScanner {
    private static final SqlTokenizer.Options OPTIONS = new SqlTokenizer.Options(false, false, false, false);

    private DuckDbStatementScanner() {
    }

    /**
     * @param tokens    the statement tokens, comments excluded and the terminating semicolon not included
     * @param endOffset offset just past the terminating semicolon, or past the last token when there is none
     */
    record Statement(List<Token> tokens, int endOffset) {
        int startOffset() {
            return tokens.getFirst().start();
        }
    }

    static List<Statement> split(String sql) {
        var statements = new ArrayList<Statement>();
        if (sql == null || sql.isEmpty()) {
            return statements;
        }

        var current = new ArrayList<Token>();
        var depth = 0;
        for (var token : SqlTokenizer.tokenize(sql, OPTIONS)) {
            if (token.type() == TokenType.COMMENT) {
                continue;
            }
            if (token.isSymbol("(")) {
                depth++;
            } else if (token.isSymbol(")") && depth > 0) {
                depth--;
            } else if (token.isSymbol(";") && depth == 0) {
                if (!current.isEmpty()) {
                    statements.add(new Statement(List.copyOf(current), token.end()));
                    current.clear();
                }
                continue;
            }
            current.add(token);
        }
        if (!current.isEmpty()) {
            statements.add(new Statement(List.copyOf(current), current.getLast().end()));
        }
        return statements;
    }
}
