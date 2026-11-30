package io.kestra.plugin.jdbc.openedge;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.common.FetchType;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@KestraTest
@EnabledIfEnvironmentVariable(named = "OPENEDGE_JDBC_URL", matches = ".+")
class OpenEdgeIntegrationTest {
    private static final String QUERY_SQL = "SELECT TOP 1 1 AS answer FROM SYSPROGRESS.SYSTABLES";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void querySupportsFetchOne() throws Exception {
        var output = query(FetchType.FETCH_ONE).run(runContextFactory.of());

        assertNotNull(output.getRow());
        assertEquals(1, output.getSize());
    }

    @Test
    void querySupportsFetch() throws Exception {
        var output = query(FetchType.FETCH).run(runContextFactory.of());

        assertEquals(1, output.getRows().size());
        assertEquals(1, output.getSize());
    }

    @Test
    void querySupportsStore() throws Exception {
        var output = query(FetchType.STORE).run(runContextFactory.of());

        assertNotNull(output.getUri());
        assertEquals(1, output.getSize());
    }

    @Test
    void queriesExecuteMultipleStatements() throws Exception {
        var task = Queries.builder()
            .id(IdUtils.create())
            .url(Property.ofValue(System.getenv("OPENEDGE_JDBC_URL")))
            .username(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_USERNAME", "")))
            .password(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_PASSWORD", "")))
            .sql(Property.ofValue(
                "SELECT TOP 1 1 AS first_value FROM SYSPROGRESS.SYSTABLES; "
                    + "SELECT TOP 1 2 AS second_value FROM SYSPROGRESS.SYSTABLES"
            ))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        var output = task.run(runContextFactory.of());

        assertEquals(2, output.getOutputs().size());
    }

    @Test
    void triggerRunsItsQuery() throws Exception {
        var trigger = Trigger.builder()
            .id(IdUtils.create())
            .type(Trigger.class.getName())
            .url(Property.ofValue(System.getenv("OPENEDGE_JDBC_URL")))
            .username(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_USERNAME", "")))
            .password(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_PASSWORD", "")))
            .sql(Property.ofValue(QUERY_SQL))
            .fetchType(Property.ofValue(FetchType.FETCH))
            .build();

        var output = trigger.runQuery(runContextFactory.of());

        assertEquals(1, output.getSize());
        assertEquals(1, output.getRows().size());
    }

    private Query query(FetchType fetchType) {
        return Query.builder()
            .id(IdUtils.create())
            .url(Property.ofValue(System.getenv("OPENEDGE_JDBC_URL")))
            .username(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_USERNAME", "")))
            .password(Property.ofValue(System.getenv().getOrDefault("OPENEDGE_JDBC_PASSWORD", "")))
            .sql(Property.ofValue(QUERY_SQL))
            .fetchType(Property.ofValue(fetchType))
            .build();
    }
}
