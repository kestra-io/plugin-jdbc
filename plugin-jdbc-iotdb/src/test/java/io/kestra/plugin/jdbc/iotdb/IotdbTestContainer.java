package io.kestra.plugin.jdbc.iotdb;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;

final class IotdbTestContainer {
    static final String USERNAME = "root";
    static final String PASSWORD = "root";
    static final int RPC_PORT = 6667;
    private static final String CONTAINER_MEMORY = "768M";

    private IotdbTestContainer() {
    }

    static GenericContainer<?> create(String image) {
        return create(image, null);
    }

    static GenericContainer<?> create(String image, String timestampPrecision) {
        return new GenericContainer<>(DockerImageName.parse(image))
            .withExposedPorts(RPC_PORT)
            .withCommand("bash", "-c", startupCommand(timestampPrecision))
            .waitingFor(new WaitAllStrategy()
                .withStrategy(Wait.forLogMessage(".*Congratulations, IoTDB DataNode is set up successfully.*", 1))
                .withStrategy(Wait.forListeningPort())
                .withStartupTimeout(Duration.ofMinutes(5)))
            .withStartupAttempts(1);
    }

    static String baseUrl(GenericContainer<?> container) {
        return "jdbc:iotdb://" + container.getHost() + ":" + container.getMappedPort(RPC_PORT);
    }

    // The image pins MEMORY_SIZE and binds RPC to localhost by default; the command rewrites both before start.
    private static String startupCommand(String timestampPrecision) {
        return "set -e; "
            + "set_property() { key=\"$1\"; value=\"$2\"; file=\"$3\"; "
            + "sed -i \"/^${key}=/d\" \"$file\"; printf '%s=%s\\n' \"$key\" \"$value\" >> \"$file\"; "
            + "grep -q \"^${key}=${value}$\" \"$file\" || { echo \"failed to set ${key}\" >&2; exit 1; }; }; "
            + "set_property MEMORY_SIZE " + CONTAINER_MEMORY + " /iotdb/conf/datanode-env.sh; "
            + "set_property dn_rpc_address 0.0.0.0 /iotdb/conf/iotdb-system.properties; "
            + (timestampPrecision == null ? "" : "set_property timestamp_precision " + timestampPrecision + " /iotdb/conf/iotdb-system.properties; ")
            + "exec /iotdb/sbin/entrypoint.sh all";
    }
}
