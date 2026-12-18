package io.kestra.plugin.jdbc.duckdb;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class DuckDbPathRewriterTest {
    private static final Path ROOT = Path.of("/work/dir");

    private static String rewrite(String sql) {
        return DuckDbPathRewriter.rewrite(sql, ROOT);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
        "SELECT * FROM read_csv_auto('in.csv')|SELECT * FROM read_csv_auto('/work/dir/in.csv')",
        "SELECT * FROM read_parquet('sub/in.parquet', hive_partitioning=true)|SELECT * FROM read_parquet('/work/dir/sub/in.parquet', hive_partitioning=true)",
        "SELECT * FROM read_csv_auto('./in.csv')|SELECT * FROM read_csv_auto('/work/dir/in.csv')",
        "SELECT * FROM read_csv(['a.csv', 'b.csv'], header=true)|SELECT * FROM read_csv(['/work/dir/a.csv', '/work/dir/b.csv'], header=true)",
        "SELECT * FROM read_csv_auto('**/*-outcomes.csv', union_by_name=true, filename=true)|SELECT * FROM read_csv_auto('/work/dir/**/*-outcomes.csv', union_by_name=true, filename=true)",
        "SELECT * FROM glob('*.csv')|SELECT * FROM glob('/work/dir/*.csv')",
        "SELECT * FROM sniff_csv('in.csv')|SELECT * FROM sniff_csv('/work/dir/in.csv')",
        "SELECT * FROM parquet_metadata('in.parquet')|SELECT * FROM parquet_metadata('/work/dir/in.parquet')",
        "SELECT * FROM read_ion('sample.ion')|SELECT * FROM read_ion('/work/dir/sample.ion')",
        "SELECT * FROM delta_scan('table')|SELECT * FROM delta_scan('/work/dir/table')",
        "SELECT * FROM iceberg_scan('table')|SELECT * FROM iceberg_scan('/work/dir/table')",
        "SELECT * FROM 'in.csv'|SELECT * FROM '/work/dir/in.csv'",
        "SELECT * FROM a JOIN 'in.csv' USING (id)|SELECT * FROM a JOIN '/work/dir/in.csv' USING (id)",
        "SELECT * FROM (SELECT * FROM 'in.csv')|SELECT * FROM (SELECT * FROM '/work/dir/in.csv')",
        "COPY (SELECT 1 AS id) TO 'out.csv' (HEADER)|COPY (SELECT 1 AS id) TO '/work/dir/out.csv' (HEADER)",
        "COPY tbl FROM 'in.csv' (HEADER)|COPY tbl FROM '/work/dir/in.csv' (HEADER)",
        "COPY (SELECT * FROM read_csv('in.csv')) TO 'out.parquet'|COPY (SELECT * FROM read_csv('/work/dir/in.csv')) TO '/work/dir/out.parquet'",
        "ATTACH 'other.db' AS o|ATTACH '/work/dir/other.db' AS o",
        "ATTACH DATABASE IF NOT EXISTS 'other.db' AS o|ATTACH DATABASE IF NOT EXISTS '/work/dir/other.db' AS o",
        "EXPORT DATABASE 'export'|EXPORT DATABASE '/work/dir/export'",
        "IMPORT DATABASE 'export'|IMPORT DATABASE '/work/dir/export'",
        "SELECT 1; COPY (SELECT 2) TO 'x.csv'; SELECT * FROM read_csv('x.csv')|SELECT 1; COPY (SELECT 2) TO '/work/dir/x.csv'; SELECT * FROM read_csv('/work/dir/x.csv')"
    })
    void rewritesPathPositions(String sql, String expected) {
        assertThat(rewrite(sql), is(expected));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT * FROM read_csv_auto('/etc/hostname')",
        "SELECT * FROM read_csv_auto('/work/dir/in.csv')",
        "SELECT * FROM read_csv_auto('https://example.com/in.csv')",
        "SELECT * FROM read_parquet('s3://bucket/in.parquet')",
        "SELECT * FROM read_csv_auto('../in.csv')",
        "SELECT * FROM read_csv_auto('sub/../../in.csv')",
        "SELECT * FROM read_csv_auto('~/in.csv')",
        "SELECT 'in.csv' AS label",
        "SELECT * FROM t WHERE name = 'x.csv'",
        "SELECT * FROM read_csv('/work/dir/in.csv', delim=';', columns={'a': 'INT'})",
        "SELECT * FROM read_csv('/work/dir/in.csv', delim='|')",
        "SELECT extract(year FROM '2024-01-01'::DATE)",
        "SELECT trim(BOTH 'x' FROM 'xxabcxx')",
        "SELECT * FROM t WHERE a IS DISTINCT FROM 'x.csv'",
        "SELECT * FROM read_csv('a' || '.csv')",
        "SELECT * FROM read_csv(getvariable('f'))",
        "SELECT * -- FROM read_csv('in.csv')\nFROM t",
        "SELECT /* read_csv('in.csv') */ 1",
        "SELECT $$ read_csv('in.csv') $$",
        "SELECT E'in.csv'",
        "ATTACH 'host=localhost dbname=x' AS pg (TYPE postgres)",
        "ATTACH 'sqlite:other.db' AS s",
        "ATTACH ':memory:' AS m",
        "SELECT * FROM t WHERE name IN ('a.csv', 'b.csv')",
        "INSERT INTO t VALUES ('in.csv')"
    })
    void leavesEverythingElseUnchanged(String sql) {
        assertThat(rewrite(sql), is(sql));
    }

    @Test
    void doublesSingleQuotesInTheResolvedPath() {
        assertThat(
            rewrite("SELECT * FROM read_csv('it''s.csv')"),
            is("SELECT * FROM read_csv('/work/dir/it''s.csv')")
        );
    }

    @Test
    void keepsSurroundingSqlByteForByte() {
        var sql = "-- header\nSELECT  *\n  FROM   read_csv_auto( 'in.csv' )  /* tail */ ;";
        assertThat(rewrite(sql), is("-- header\nSELECT  *\n  FROM   read_csv_auto( '/work/dir/in.csv' )  /* tail */ ;"));
    }
}
