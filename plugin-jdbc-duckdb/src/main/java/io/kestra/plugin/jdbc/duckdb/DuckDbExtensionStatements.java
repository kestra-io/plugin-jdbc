package io.kestra.plugin.jdbc.duckdb;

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
    static final Set<String> CORE_EXTENSIONS = Set.of("httpfs", "azure", "aws", "json", "parquet", "icu", "legacy_parser");

    private DuckDbExtensionStatements() {
    }

    private record Match(int start, int end, boolean install, String name) {
    }

    static Set<String> requested(String sql) {
        var names = new LinkedHashSet<String>();
        find(sql).forEach(match -> names.add(match.name()));
        return names;
    }

    static String rewrite(String sql) {
        var result = new StringBuilder(sql);
        var matches = find(sql);
        for (var i = matches.size() - 1; i >= 0; i--) {
            var match = matches.get(i);
            if (match.install()) {
                result.replace(match.start(), match.end(), "LOAD " + match.name());
            }
        }
        return result.toString();
    }

    private static List<Match> find(String sql) {
        var matches = new ArrayList<Match>();
        for (var statement : DuckDbStatementScanner.split(sql)) {
            var tokens = statement.tokens();
            var verb = tokens.getFirst().isWord("force") && tokens.size() > 1 && tokens.get(1).isWord("install") ? 1 : 0;
            var install = tokens.get(verb).isWord("install");
            if (!install && !tokens.get(verb).isWord("load")) {
                continue;
            }
            var nameIndex = verb + 1;
            // "INSTALL AND LOAD x" is DuckDB's combined form.
            if (install && nameIndex + 1 < tokens.size() && tokens.get(nameIndex).isWord("and") && tokens.get(nameIndex + 1).isWord("load")) {
                nameIndex += 2;
            }
            if (nameIndex >= tokens.size() || tokens.get(nameIndex).type() != TokenType.WORD) {
                continue;
            }
            var name = tokens.get(nameIndex).lower();
            if (!CORE_EXTENSIONS.contains(name)) {
                continue;
            }

            var last = nameIndex;
            if (nameIndex + 1 < tokens.size() && tokens.get(nameIndex + 1).isWord("from")) {
                var repository = nameIndex + 2 < tokens.size() ? tokens.get(nameIndex + 2) : null;
                if (!install || repository == null || !repository.text().equalsIgnoreCase("core")
                    || (repository.type() != TokenType.WORD && repository.type() != TokenType.STRING)) {
                    continue;
                }
                last = nameIndex + 2;
            }
            if (last + 1 < tokens.size()) {
                continue;
            }
            matches.add(new Match(tokens.getFirst().start(), tokens.get(last).end(), install, name));
        }
        return matches;
    }
}
