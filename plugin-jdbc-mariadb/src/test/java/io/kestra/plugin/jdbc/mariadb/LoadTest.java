package io.kestra.plugin.jdbc.mariadb;

import com.google.common.collect.ImmutableMap;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mariadb.jdbc.Configuration;

import java.sql.SQLException;
import java.util.Properties;

import static io.kestra.core.models.tasks.common.FetchType.NONE;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
public class LoadTest {
    private static final String BASE_URL = "jdbc:mariadb://127.0.0.1:64791/kestra";
    private static final String LOAD_PASSWD = "LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE passwd FIELDS TERMINATED BY ','";
    private static final int ER_LOAD_DATA_LOCAL_INFILE_DISABLED = 4166;

    @Inject
    RunContextFactory runContextFactory;

    @ParameterizedTest
    @ValueSource(strings = {
        "",
        "?allowLocalInfile=true",
        "?ALLOWLOCALINFILE=true",
        "?allowLocalInfile",
        "?allowLoadLocalInfile=true"
    })
    void localInfileIsDisabled(String urlSuffix) throws Exception {
        var runContext = runContextFactory.of(ImmutableMap.of());

        runQuery(runContext, BASE_URL, "CREATE TABLE IF NOT EXISTS passwd (password TEXT)");

        var url = "%s%s".formatted(BASE_URL, urlSuffix);
        var exception = assertThrows(SQLException.class, () -> runQuery(runContext, url, LOAD_PASSWD));
        assertEquals(ER_LOAD_DATA_LOCAL_INFILE_DISABLED, exception.getErrorCode(), exception.getMessage());
    }

    @Test
    void driverConfigurationDisablesLocalInfile() throws Exception {
        var props = new Properties();
        props.put("jdbc.url", "%s?allowLocalInfile=true&ALLOWLOCALINFILE=true".formatted(BASE_URL));

        var result = MariaDbUtils.createMariaDbProperties(props, false);
        var configuration = Configuration.parse((String) result.get("jdbc.url"), result);

        assertFalse(configuration.allowLocalInfile());
    }

    @Test
    void inputFileIsRejected() {
        var runContext = runContextFactory.of(ImmutableMap.of());

        var exception = assertThrows(IllegalArgumentException.class, () -> Query.builder()
            .url(Property.ofValue(BASE_URL))
            .username(Property.ofValue("root"))
            .password(Property.ofValue("mariadb_passwd"))
            .inputFile("{{ inputs.file }}")
            .sql(Property.ofValue("SELECT 1"))
            .build()
            .run(runContext));

        assertEquals(MariaDbUtils.INPUT_FILE_UNSUPPORTED, exception.getMessage());
    }

    private void runQuery(RunContext runContext, String url, String sql) throws Exception {
        Query.builder()
            .url(Property.ofValue(url))
            .username(Property.ofValue("root"))
            .password(Property.ofValue("mariadb_passwd"))
            .fetchType(Property.ofValue(NONE))
            .sql(Property.ofValue(sql))
            .build()
            .run(runContext);
    }
}
