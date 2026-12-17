package io.kestra.plugin.jdbc.duckdb;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Set;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

class DuckDbSettingStatementsTest {
    @ParameterizedTest
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
        "SET threads = 2|SELECT 1 WHERE false|SET threads = 2",
        "SET GLOBAL threads TO 4; SELECT 1|SELECT 1|SET GLOBAL threads TO 4",
        "SELECT 1; SET memory_limit='1GB'; SELECT 2;|SELECT 1; SELECT 2;|SET memory_limit='1GB'",
        "set TIMEZONE = 'UTC'; SELECT 1|SELECT 1|set TIMEZONE = 'UTC'",
        "SET s3_region = 'eu-west-1'; SELECT 1|SELECT 1|SET s3_region = 'eu-west-1'",
        "SET s3_uploader_max_filesize = '100MB'; SELECT 1|SELECT 1|SET s3_uploader_max_filesize = '100MB'",
        "SET http_timeout = 30; SELECT 1|SELECT 1|SET http_timeout = 30",
        "RESET threads; SELECT 1|SELECT 1|RESET threads",
        "SET SESSION azure_transport_option_type = curl; SELECT 1|SELECT 1|SET SESSION azure_transport_option_type = curl"
    })
    void hoistsAllowlistedSettings(String sql, String remaining, String hoisted) {
        var result = DuckDbSettingStatements.hoist(sql);

        assertThat(result.sql().replaceAll("\\s+", " ").trim(), is(remaining));
        assertThat(result.statements(), is(List.of(hoisted.split("\\|"))));
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SET file_search_path = '/etc'",
        "SET secret_directory = '/tmp'",
        "SET allowed_directories = ['/']",
        "SET enable_external_access = true",
        "SET s3_region = 'a' || 'b'",
        "SET threads = 1 + 1",
        "SET threads = getvariable('x')",
        "SET VARIABLE threads = 2",
        "SET http_logging_output = '/tmp/x'",
        "SET azure_ca_cert_file = '/tmp/x'",
        "SET s3_path_style = 'x/y'",
        "SET s3_url_scheme_aliases = ['a']",
        "SET \"threads\" = 2",
        "SELECT 'SET threads = 2'",
        "SELECT 1 /* SET threads = 2 */",
        "-- SET threads = 2\nSELECT 1",
        "SELECT $$SET threads = 2$$",
        "SELECT * FROM (SELECT 1) WHERE x IN (SET threads)",
        "SELECT http_status FROM t"
    })
    void leavesEverythingElseUnchanged(String sql) {
        var result = DuckDbSettingStatements.hoist(sql);

        assertThat(result.statements(), is(List.of()));
        assertThat(result.sql(), is(sql));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "SET threads = 4; SELECT 1|",
        "SET memory_limit = '1GB'; SET TimeZone = 'UTC'; SELECT 1|",
        "SET s3_region = 'eu-west-1'; SELECT 1|httpfs",
        "SET http_timeout = 30; SELECT 1|httpfs",
        "SET hf_endpoint = 'x'; SELECT 1|httpfs",
        "SET azure_account_name = 'x'; SELECT 1|azure",
        "SELECT http_status FROM t|"
    })
    void onlyRemoteSettingsPreloadAnExtension(String sql, String expected) {
        var hoisted = DuckDbSettingStatements.hoist(sql);

        var extensions = DuckDbSandbox.extensionsNeeded(hoisted.sql(), hoisted);

        assertThat(extensions, is(expected == null ? Set.<String>of() : Set.of(expected)));
    }

    @ParameterizedTest
    @CsvSource({
        "threads, true", "Memory_Limit, true", "s3_region, true", "s3_uploader_max_filesize, true", "http_proxy, true", "hf_endpoint, true",
        "http_logging_output, false", "azure_ca_cert_file, false", "s3_cert_path, false", "file_search_path, false", "enable_logging, false",
        "azure_storage_connection_string, true", "s3_uploader_max_parts_per_file, true", "azure_storage_path, false", "logging_storage, false", "allowed_directories, false", "lock_configuration, false"
    })
    void classifiesSettingNames(String name, boolean expected) {
        assertThat(DuckDbSettingStatements.isHoistable(name), is(expected));
    }
}
