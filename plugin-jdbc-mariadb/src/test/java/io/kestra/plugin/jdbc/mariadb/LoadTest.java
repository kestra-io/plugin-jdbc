package io.kestra.plugin.jdbc.mariadb;

import com.google.common.collect.ImmutableMap;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.junit.annotations.KestraTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;

import static io.kestra.core.models.tasks.common.FetchType.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
public class LoadTest {
    private static final String LOAD_PASSWD = "LOAD DATA LOCAL INFILE '/etc/passwd' INTO TABLE passwd FIELDS TERMINATED BY ','";

    @Inject
    RunContextFactory runContextFactory;

    @Test
    void localInfileIsDisabled() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        runQuery(runContext, "jdbc:mariadb://127.0.0.1:64791/kestra", "CREATE TABLE IF NOT EXISTS passwd (password TEXT)");

        assertThrows(SQLException.class, () -> runQuery(runContext, "jdbc:mariadb://127.0.0.1:64791/kestra", LOAD_PASSWD));
    }

    @Test
    void urlCannotEnableLocalInfile() throws Exception {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        runQuery(runContext, "jdbc:mariadb://127.0.0.1:64791/kestra", "CREATE TABLE IF NOT EXISTS passwd (password TEXT)");

        assertThrows(SQLException.class, () -> runQuery(runContext, "jdbc:mariadb://127.0.0.1:64791/kestra?ALLOWLOCALINFILE=true", LOAD_PASSWD));
    }

    @Test
    void inputFileIsRejected() {
        RunContext runContext = runContextFactory.of(ImmutableMap.of());

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> Query.builder()
            .url(Property.ofValue("jdbc:mariadb://127.0.0.1:64791/kestra"))
            .username(Property.ofValue("root"))
            .password(Property.ofValue("mariadb_passwd"))
            .inputFile("{{ inputs.file }}")
            .sql(Property.ofValue("SELECT 1"))
            .build()
            .run(runContext));

        assertEquals("The `inputFile` property is no longer supported because LOAD DATA LOCAL INFILE is disabled for security reasons. Remove it from the task.", exception.getMessage());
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
