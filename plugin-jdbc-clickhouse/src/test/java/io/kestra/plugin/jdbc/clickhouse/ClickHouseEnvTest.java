package io.kestra.plugin.jdbc.clickhouse;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.runners.TaskCommands;
import io.kestra.core.models.tasks.runners.TaskRunner;
import io.kestra.core.models.tasks.runners.TaskRunnerDetailResult;
import io.kestra.core.models.tasks.runners.TaskRunnerResult;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ClickHouseEnvTest {
    private static final Map<String, String> ENV = Map.of("{{ inputs.name }}", "{{ inputs.value }}");
    private static final Map<String, Object> INPUTS = Map.of("name", "MY_KEY", "value", "{{ inputs.name }}");

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void localCliShouldRenderEnvOnce() throws Exception {
        var taskRunner = new CapturingTaskRunner();
        var task = ClickHouseLocalCLI.builder()
            .id(IdUtils.create())
            .type(ClickHouseLocalCLI.class.getName())
            .taskRunner(taskRunner)
            .env(ENV)
            .commands(Property.ofValue(List.of("SELECT 1")))
            .build();

        task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS));

        assertThat(taskRunner.env, hasEntry("MY_KEY", "{{ inputs.name }}"));
    }

    @Test
    void chDBShouldRenderEnvOnce() {
        var taskRunner = new CapturingTaskRunner();
        var task = ChDB.builder()
            .id(IdUtils.create())
            .type(ChDB.class.getName())
            .taskRunner(taskRunner)
            .env(ENV)
            .query(Property.ofValue("SELECT 1"))
            .build();

        // The capturing runner executes nothing, so the expected output file is missing.
        assertThrows(IllegalStateException.class, () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS)));

        assertThat(taskRunner.env, hasEntry("MY_KEY", "{{ inputs.name }}"));
    }

    // Public because the annotation processor registers every task runner as a plugin, and a private one breaks plugin discovery.
    public static class CapturingTaskRunner extends TaskRunner<TaskRunnerDetailResult> {
        private Map<String, String> env;

        public CapturingTaskRunner() {
            this.type = CapturingTaskRunner.class.getName();
        }

        @Override
        public TaskRunnerResult<TaskRunnerDetailResult> run(RunContext runContext, TaskCommands taskCommands, List<String> filesToDownload) {
            this.env = taskCommands.getEnv();
            return new TaskRunnerResult<>(0, taskCommands.getLogConsumer());
        }
    }
}
