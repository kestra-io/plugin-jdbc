package io.kestra.plugin.jdbc.snowflake;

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

@KestraTest
class SnowflakeCLIContainerImageTest {
    private static final Map<String, Object> INPUTS = Map.of("image", "my-image:1.0");

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldRenderContainerImage() throws Exception {
        var taskRunner = new CapturingTaskRunner();
        var task = SnowflakeCLI.builder()
            .id(IdUtils.create())
            .type(SnowflakeCLI.class.getName())
            .taskRunner(taskRunner)
            .containerImage("{{ inputs.image }}")
            .account(Property.ofValue("account"))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("password"))
            .commands(Property.ofValue(List.of("snow connection test")))
            .build();

        task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS));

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
