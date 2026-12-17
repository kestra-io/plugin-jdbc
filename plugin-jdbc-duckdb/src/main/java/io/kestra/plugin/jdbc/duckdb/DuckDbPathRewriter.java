package io.kestra.plugin.jdbc.duckdb;

import io.kestra.plugin.jdbc.SqlTokenizer;
import io.kestra.plugin.jdbc.SqlTokenizer.Token;
import io.kestra.plugin.jdbc.SqlTokenizer.TokenType;

import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Maps relative file literals found at a path position into the task working directory.
 * <p>
 * DuckDB resolves relative paths against the process directory, which the sandbox refuses. This is a
 * compatibility layer only: it never produces a path outside the working directory, and a literal it
 * does not recognise reaches DuckDB unchanged, where the sandbox decides.
 */
final class DuckDbPathRewriter {
    private static final SqlTokenizer.Options OPTIONS = new SqlTokenizer.Options(false, false, false, false);
    private static final Pattern FILE_FUNCTION = Pattern.compile(
        "read_.*|.*_scan|glob|sniff_csv|parquet_metadata|parquet_schema|parquet_file_metadata|parquet_kv_metadata|st_read|iceberg_.*"
    );
    private static final Pattern SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*:");
    private static final Set<String> SUBQUERY_STARTS = Set.of("select", "with", "from", "values");

    private DuckDbPathRewriter() {
    }

    private static final class Frame {
        final boolean bracket;
        final boolean fileFunction;
        final boolean subquery;
        final boolean fileList;
        int argIndex;

        Frame(boolean bracket, boolean fileFunction, boolean subquery, boolean fileList) {
            this.bracket = bracket;
            this.fileFunction = fileFunction;
            this.subquery = subquery;
            this.fileList = fileList;
        }
    }

    private record Edit(int start, int end, String replacement) {
    }

    static String rewrite(String sql, Path root) {
        if (sql == null || sql.isEmpty()) {
            return sql;
        }

        var tokens = SqlTokenizer.tokenize(sql, OPTIONS).stream()
            .filter(token -> token.type() != TokenType.COMMENT)
            .toList();
        var edits = new ArrayList<Edit>();
        Deque<Frame> stack = new ArrayDeque<>();
        String statementKind = null;
        var statementStringSeen = false;

        for (var i = 0; i < tokens.size(); i++) {
            var token = tokens.get(i);
            var previous = i > 0 ? tokens.get(i - 1) : null;
            var next = i + 1 < tokens.size() ? tokens.get(i + 1) : null;

            if (statementKind == null) {
                statementKind = token.type() == TokenType.WORD ? token.lower() : "";
            }

            if (token.type() == TokenType.SYMBOL) {
                switch (token.text()) {
                    case ";" -> {
                        if (stack.isEmpty()) {
                            statementKind = null;
                            statementStringSeen = false;
                        }
                    }
                    case "(" -> {
                        var name = previous != null && previous.type() == TokenType.WORD ? previous.lower() : null;
                        var subquery = next != null && next.type() == TokenType.WORD && SUBQUERY_STARTS.contains(next.lower());
                        stack.push(new Frame(false, name != null && FILE_FUNCTION.matcher(name).matches(), subquery, false));
                    }
                    case "[" -> {
                        var top = stack.peek();
                        var fileList = top != null && !top.bracket && top.fileFunction && top.argIndex == 0
                            && previous != null && previous.isSymbol("(");
                        stack.push(new Frame(true, false, false, fileList));
                    }
                    case ")", "]" -> {
                        if (!stack.isEmpty()) {
                            stack.pop();
                        }
                    }
                    case "," -> {
                        if (!stack.isEmpty()) {
                            stack.peek().argIndex++;
                        }
                    }
                    default -> {
                    }
                }
                continue;
            }

            if (token.type() != TokenType.STRING) {
                continue;
            }
            // E'..' and similar prefixes: not a plain literal, leave it to DuckDB.
            if (previous != null && previous.type() == TokenType.WORD && previous.end() == token.start()) {
                continue;
            }

            var top = stack.peek();
            var position = isPathPosition(tokens, i, top, stack.isEmpty(), statementKind, statementStringSeen);
            if (position.pathPosition()) {
                statementStringSeen = statementStringSeen || position.consumesStatementString();
                var rewritten = resolve(token.text(), root, "attach".equals(statementKind));
                rewritten.ifPresent(path -> edits.add(new Edit(token.start(), token.end(), "'" + path.replace("'", "''") + "'")));
            }
        }

        if (edits.isEmpty()) {
            return sql;
        }
        var result = new StringBuilder(sql);
        for (var j = edits.size() - 1; j >= 0; j--) {
            var edit = edits.get(j);
            result.replace(edit.start(), edit.end(), edit.replacement());
        }
        return result.toString();
    }

    private record Position(boolean pathPosition, boolean consumesStatementString) {
        static final Position NO = new Position(false, false);
        static final Position YES = new Position(true, false);
        static final Position STATEMENT_STRING = new Position(true, true);
    }

    private static Position isPathPosition(
        List<Token> tokens, int index, Frame top, boolean statementLevel, String statementKind, boolean statementStringSeen
    ) {
        var previous = index > 0 ? tokens.get(index - 1) : null;
        var next = index + 1 < tokens.size() ? tokens.get(index + 1) : null;
        if (previous == null) {
            return Position.NO;
        }

        if (top != null) {
            if (!top.bracket && top.fileFunction && top.argIndex == 0 && previous.isSymbol("(") && isClosing(next, ")")) {
                return Position.YES;
            }
            if (top.bracket && top.fileList && (previous.isSymbol("[") || previous.isSymbol(",")) && isClosing(next, "]")) {
                return Position.YES;
            }
        }

        if ((previous.isWord("from") || previous.isWord("join")) && (top == null || top.subquery)
            && !(index >= 2 && tokens.get(index - 2).isWord("distinct"))) {
            return Position.YES;
        }

        if (!statementLevel || statementKind == null) {
            return Position.NO;
        }
        switch (statementKind) {
            case "copy" -> {
                return previous.isWord("to") || previous.isWord("from") ? Position.YES : Position.NO;
            }
            case "attach" -> {
                return !statementStringSeen && (previous.isWord("attach") || previous.isWord("database") || previous.isWord("exists"))
                    ? Position.STATEMENT_STRING : Position.NO;
            }
            case "export", "import" -> {
                return !statementStringSeen && previous.type() == TokenType.WORD ? Position.STATEMENT_STRING : Position.NO;
            }
            default -> {
                return Position.NO;
            }
        }
    }

    private static boolean isClosing(Token next, String closing) {
        return next != null && (next.isSymbol(",") || next.isSymbol(closing));
    }

    static Optional<String> resolve(String literal, Path root, boolean connectionStringAware) {
        if (literal.isBlank() || literal.indexOf('\0') >= 0
            || literal.startsWith("~") || literal.startsWith("/") || literal.startsWith("\\")
            || SCHEME.matcher(literal).find() || literal.startsWith(":")) {
            return Optional.empty();
        }
        if (connectionStringAware && literal.contains("=")) {
            return Optional.empty();
        }
        for (var segment : literal.split("[/\\\\]")) {
            if (segment.equals("..")) {
                return Optional.empty();
            }
        }

        try {
            var resolved = root.resolve(literal).normalize();
            return resolved.startsWith(root) ? Optional.of(resolved.toString()) : Optional.empty();
        } catch (InvalidPathException e) {
            return Optional.empty();
        }
    }
}
