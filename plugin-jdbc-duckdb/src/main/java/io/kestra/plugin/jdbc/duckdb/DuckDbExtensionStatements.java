package io.kestra.plugin.jdbc.duckdb;

import io.kestra.plugin.jdbc.SqlTokenizer;
import io.kestra.plugin.jdbc.SqlTokenizer.TokenType;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Finds statement-level {@code INSTALL}/{@code LOAD} of core extensions.
 * <p>
 * {@code INSTALL} writes to the extension directory, which the sandbox refuses, so the plugin installs and loads
 * these extensions before the sandbox and rewrites {@code INSTALL x} into {@code LOAD x}. Best effort:
 * any other statement is left unchanged and DuckDB decides.
 */
final class DuckDbExtensionStatements {
    static final Set<String> CORE_EXTENSIONS = Set.of("httpfs", "azure", "aws", "json", "parquet", "icu");

    private static final SqlTokenizer.Options OPTIONS = new SqlTokenizer.Options(false, false, false, false);

    private DuckDbExtensionStatements() {
    }

    private record Statement(int start, int end, boolean install, String name) {
    }

    static Set<String> requested(String sql) {
        var names = new LinkedHashSet<String>();
        find(sql).forEach(statement -> names.add(statement.name()));
        return names;
    }

    static String rewrite(String sql) {
        var result = new StringBuilder(sql);
        var statements = find(sql);
        for (var i = statements.size() - 1; i >= 0; i--) {
            var statement = statements.get(i);
            if (statement.install()) {
                result.replace(statement.start(), statement.end(), "LOAD " + statement.name());
            }
        }
        return result.toString();
    }

    private static List<Statement> find(String sql) {
        if (sql == null || sql.isEmpty()) {
            return List.of();
        }
        var tokens = SqlTokenizer.tokenize(sql, OPTIONS).stream()
            .filter(token -> token.type() != TokenType.COMMENT)
            .toList();
        var statements = new ArrayList<Statement>();
        var statementStart = true;

        for (var i = 0; i < tokens.size(); i++) {
            var token = tokens.get(i);
            if (token.isSymbol(";")) {
                statementStart = true;
                continue;
            }
            if (!statementStart) {
                continue;
            }
            statementStart = false;

            var verb = i;
            if (token.isWord("force") && i + 1 < tokens.size() && tokens.get(i + 1).isWord("install")) {
                verb = i + 1;
            }
            var install = tokens.get(verb).isWord("install");
            if (!install && !tokens.get(verb).isWord("load")) {
                continue;
            }
            if (verb + 1 >= tokens.size() || tokens.get(verb + 1).type() != TokenType.WORD) {
                continue;
            }
            var name = tokens.get(verb + 1).lower();
            if (!CORE_EXTENSIONS.contains(name)) {
                continue;
            }

            var last = verb + 1;
            if (verb + 2 < tokens.size() && tokens.get(verb + 2).isWord("from")) {
                var repository = verb + 3 < tokens.size() ? tokens.get(verb + 3) : null;
                if (!install || repository == null || !repository.text().equalsIgnoreCase("core")
                    || (repository.type() != TokenType.WORD && repository.type() != TokenType.STRING)) {
                    continue;
                }
                last = verb + 3;
            }
            var after = last + 1 < tokens.size() ? tokens.get(last + 1) : null;
            if (after != null && !after.isSymbol(";")) {
                continue;
            }
            statements.add(new Statement(token.start(), tokens.get(last).end(), install, name));
        }
        return statements;
    }
}
