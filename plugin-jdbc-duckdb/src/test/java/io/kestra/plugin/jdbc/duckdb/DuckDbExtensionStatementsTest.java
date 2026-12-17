package io.kestra.plugin.jdbc.duckdb;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class DuckDbExtensionStatementsTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "INSTALL httpfs|LOAD httpfs",
        "install httpfs;|LOAD httpfs;",
        "FORCE INSTALL httpfs|LOAD httpfs",
        "INSTALL httpfs FROM core|LOAD httpfs",
        "INSTALL json; INSTALL parquet; SELECT 1|LOAD json; LOAD parquet; SELECT 1",
        "SELECT 1; INSTALL azure;|SELECT 1; LOAD azure;",
        "/* c */ INSTALL aws -- tail|/* c */ LOAD aws -- tail",
        "LOAD httpfs|LOAD httpfs",
        "INSTALL AND LOAD legacy_parser;|LOAD legacy_parser;",
        "install and load httpfs FROM core|LOAD httpfs",
        "INSTALL legacy_parser; SELECT 1|LOAD legacy_parser; SELECT 1"
    })
    void rewritesCoreInstallStatements(String sql, String expected) {
        assertThat(DuckDbExtensionStatements.rewrite(sql), is(expected));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "INSTALL some_unknown",
        "INSTALL httpfs FROM community",
        "INSTALL httpfs FROM 'https://example.com'",
        "SELECT 'INSTALL httpfs'",
        "SELECT 1 /* INSTALL httpfs */",
        "-- INSTALL httpfs\nSELECT 1",
        "SELECT $$INSTALL httpfs$$",
        "SELECT * FROM t WHERE a = 'x'; SELECT INSTALL",
        "INSTALL httpfs, json",
        "INSTALL AND LOAD some_unknown",
        "INSTALL AND LOAD httpfs FROM community",
        "INSTALL AND httpfs"
    })
    void leavesEverythingElseUnchanged(String sql) {
        assertThat(DuckDbExtensionStatements.rewrite(sql), is(sql));
    }
}
