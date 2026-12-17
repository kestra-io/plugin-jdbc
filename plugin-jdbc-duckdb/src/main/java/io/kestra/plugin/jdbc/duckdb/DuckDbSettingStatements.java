package io.kestra.plugin.jdbc.duckdb;

import io.kestra.plugin.jdbc.SqlTokenizer.Token;
import io.kestra.plugin.jdbc.SqlTokenizer.TokenType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Extracts plain {@code SET}/{@code RESET} statements of harmless settings so they can run before the sandbox.
 * <p>
 * The sandbox refuses every later configuration change, so these statements are executed first, in order, and
 * removed from the SQL that runs. Anything not recognised stays in the SQL and is refused by the sandbox.
 */
final class DuckDbSettingStatements {
    private static final Set<String> SETTINGS = Set.of(
        "threads", "worker_threads", "memory_limit", "max_memory", "timezone", "calendar", "preserve_insertion_order",
        "default_order", "default_null_order", "errors_as_json", "arrow_large_buffer_size", "enable_progress_bar",
        "max_expression_depth", "ordered_aggregate_threshold", "partitioned_write_flush_threshold", "binary_as_string",
        "checkpoint_threshold", "lambda_syntax", "error_on_division_by_zero", "enable_legacy_parser"
    );
    private static final List<String> SETTING_PREFIXES = List.of("s3_", "http_", "azure_", "hf_");
    // Settings that name a file or a directory can reach the host file system, so they are never hoisted.
    private static final Set<String> PATH_SEGMENTS = Set.of("file", "files", "path", "paths", "directory", "dir", "cert", "certs", "output", "storage");
    // Name parts such as "storage" and "file" also appear in options that do not take a path; these two take a connection string and a count.
    private static final Set<String> EXPLICITLY_ALLOWED = Set.of("azure_storage_connection_string", "s3_uploader_max_parts_per_file");
    private static final Set<String> SCOPES = Set.of("global", "session", "local");
    private static final String NO_OP = "SELECT 1 WHERE false";

    private DuckDbSettingStatements() {
    }

    /**
     * @param sql        the SQL to run once the hoisted statements are removed
     * @param statements the hoisted statements, in their original order
     * @param names      the lower-case names of the hoisted settings
     */
    record Hoisted(String sql, List<String> statements, List<String> names) {
    }

    static boolean isHoistable(String name) {
        var lower = name.toLowerCase(Locale.ROOT);
        if (SETTINGS.contains(lower) || EXPLICITLY_ALLOWED.contains(lower)) {
            return true;
        }
        return SETTING_PREFIXES.stream().anyMatch(lower::startsWith)
            && Arrays.stream(lower.split("_")).noneMatch(PATH_SEGMENTS::contains);
    }

    static Hoisted hoist(String sql) {
        var statements = new ArrayList<String>();
        var names = new ArrayList<String>();
        var remaining = new StringBuilder();
        var cursor = 0;

        for (var statement : DuckDbStatementScanner.split(sql)) {
            var name = hoistableName(statement.tokens());
            if (name == null) {
                continue;
            }
            statements.add(sql.substring(statement.startOffset(), statement.tokens().getLast().end()));
            names.add(name);
            remaining.append(sql, cursor, statement.startOffset());
            cursor = statement.endOffset();
        }
        if (statements.isEmpty()) {
            return new Hoisted(sql, List.of(), List.of());
        }
        remaining.append(sql, cursor, sql.length());

        var result = remaining.toString();
        return new Hoisted(DuckDbStatementScanner.split(result).isEmpty() ? NO_OP : result, statements, names);
    }

    private static String hoistableName(List<Token> tokens) {
        var isSet = tokens.getFirst().isWord("set");
        if (!isSet && !tokens.getFirst().isWord("reset")) {
            return null;
        }
        var index = 1;
        if (index < tokens.size() && tokens.get(index).type() == TokenType.WORD && SCOPES.contains(tokens.get(index).lower())) {
            index++;
        }
        if (index >= tokens.size() || tokens.get(index).type() != TokenType.WORD) {
            return null;
        }
        var name = tokens.get(index).lower();
        if (!isHoistable(name)) {
            return null;
        }
        index++;

        if (!isSet) {
            return index == tokens.size() ? name : null;
        }
        if (index >= tokens.size() || !(tokens.get(index).isSymbol("=") || tokens.get(index).isWord("to"))) {
            return null;
        }
        index++;
        if (index != tokens.size() - 1) {
            return null;
        }
        var value = tokens.get(index).type();
        return value == TokenType.STRING || value == TokenType.NUMBER || value == TokenType.WORD ? name : null;
    }
}
