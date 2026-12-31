package io.kestra.plugin.jdbc.snowflake;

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
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.is;

@KestraTest
class SnowflakeCLITaskCommandsTest {
    private static final Map<String, Object> INPUTS = Map.of("image", "my-image:1.0", "name", "MY_KEY", "value", "{{ inputs.name }}");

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

    @Test
    void shouldRenderImmutableEnvOnceAndAddCredentials() throws Exception {
        var taskRunner = new CapturingTaskRunner();
        var task = SnowflakeCLI.builder()
            .id(IdUtils.create())
            .type(SnowflakeCLI.class.getName())
            .taskRunner(taskRunner)
            .env(Map.of("{{ inputs.name }}", "{{ inputs.value }}"))
            .account(Property.ofValue("account"))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("password"))
            .commands(Property.ofValue(List.of("snow connection test")))
            .build();

        task.run(TestsUtils.mockRunContext(runContextFactory, task, INPUTS));

        assertThat(
            taskRunner.env, allOf(
                hasEntry("MY_KEY", "{{ inputs.name }}"),
                hasEntry("SNOWFLAKE_ACCOUNT", "account"),
                hasEntry("SNOWFLAKE_USER", "user"),
                hasEntry("SNOWFLAKE_PASSWORD", "password")
            )
        );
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
