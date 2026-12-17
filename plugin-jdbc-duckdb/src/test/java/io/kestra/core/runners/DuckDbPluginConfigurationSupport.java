package io.kestra.core.runners;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

/**
 * Lives in the core package because the plugin configuration setter is package-private.
 */
public final class DuckDbPluginConfigurationSupport {
    private DuckDbPluginConfigurationSupport() {
    }

    public static RunContext withAllowedPaths(RunContext runContext, List<Path> paths) {
        ((DefaultRunContext) runContext).setPluginConfiguration(Map.of("allowed-paths", paths.stream().map(Path::toString).toList()));
        return runContext;
    }
}
