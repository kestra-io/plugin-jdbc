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
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class ClickHouseContainerImageTest {
    private static final Map<String, Object> INPUTS = Map.of("image", "my-image:1.0");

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
    void chDBShouldRenderContainerImage() {
        var taskRunner = new CapturingTaskRunner();
        var task = ChDB.builder()
            .id(IdUtils.create())
            .type(ChDB.class.getName())
            .taskRunner(taskRunner)
            .containerImage("{{ inputs.image }}")
            .query(Property.ofValue("SELECT 1"))
            .build();

        // The capturing runner executes nothing, so the expected output file is missing.
        assertThrows(IllegalStateException.class, () -> task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS)));

        assertThat(taskRunner.containerImage, is("my-image:1.0"));
    }

    // Public because the annotation processor registers every task runner as a plugin, and a private one breaks plugin discovery.
    public static class CapturingTaskRunner extends TaskRunner<TaskRunnerDetailResult> {
        private String containerImage;

        public CapturingTaskRunner() {
            this.type = CapturingTaskRunner.class.getName();
        }

        @Override
        public TaskRunnerResult<TaskRunnerDetailResult> run(RunContext runContext, TaskCommands taskCommands, List<String> filesToDownload) {
            this.containerImage = taskCommands.getContainerImage();
            return new TaskRunnerResult<>(0, taskCommands.getLogConsumer());
        }
    }
}
