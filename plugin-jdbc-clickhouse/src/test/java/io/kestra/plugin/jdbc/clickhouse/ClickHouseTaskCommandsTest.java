package io.kestra.plugin.jdbc.clickhouse;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ClickHouseTaskCommandsTest {
    private static final Map<String, String> ENV = Map.of("{{ inputs.name }}", "{{ inputs.value }}");
    private static final Map<String, Object> INPUTS = Map.of("image", "my-image:1.0", "name", "MY_KEY", "value", "{{ inputs.name }}");

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void localCliShouldRenderContainerImage() throws Exception {
        var taskRunner = new CapturingTaskRunner();
        var task = ClickHouseLocalCLI.builder()
            .id(IdUtils.create())
            .type(ClickHouseLocalCLI.class.getName())
            .taskRunner(taskRunner)
            .containerImage("{{ inputs.image }}")
            .commands(Property.ofValue(List.of("SELECT 1")))
            .build();

        task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS));

        assertThat(taskRunner.containerImage, is("my-image:1.0"));
    }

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
    void chDBShouldRenderContainerImage() {
        var taskRunner = new CapturingTaskRunner();
        var task = ChDB.builder()
            .id(IdUtils.create())
            .type(ChDB.class.getName())
            .taskRunner(taskRunner)
            .containerImage("{{ inputs.image }}")
            .query(Property.ofValue("SELECT 1"))
            .build();

        runChDBWithoutOutput(task);

        assertThat(taskRunner.containerImage, is("my-image:1.0"));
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

        runChDBWithoutOutput(task);

        assertThat(taskRunner.env, hasEntry("MY_KEY", "{{ inputs.name }}"));
    }

    // The capturing runner executes nothing, so ChDB fails on the missing output file after calling it.
    private void runChDBWithoutOutput(ChDB task) {
        var exception = assertThrows(IllegalStateException.class, () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS)));
        assertThat(exception.getMessage(), containsString("did not produce expected output file"));
    }

    // Public because the annotation processor registers every task runner as a plugin, and a private one breaks plugin discovery.
    public static class CapturingTaskRunner extends TaskRunner<TaskRunnerDetailResult> {
        private String containerImage;
        private Map<String, String> env;

        public CapturingTaskRunner() {
            this.type = CapturingTaskRunner.class.getName();
        }

        @Override
        public TaskRunnerResult<TaskRunnerDetailResult> run(RunContext runContext, TaskCommands taskCommands, List<String> filesToDownload) {
            this.containerImage = taskCommands.getContainerImage();
            this.env = taskCommands.getEnv();
            return new TaskRunnerResult<>(0, taskCommands.getLogConsumer());
        }
    }
}
