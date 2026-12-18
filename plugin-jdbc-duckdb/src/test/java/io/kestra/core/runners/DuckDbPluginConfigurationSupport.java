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
        return withPluginConfiguration(runContext, Map.of("allowed-paths", paths.stream().map(Path::toString).toList()));
    }

    public static RunContext withAllowedCommunityExtensions(RunContext runContext, List<String> extensions) {
        return withPluginConfiguration(runContext, Map.of("allowed-community-extensions", extensions));
    }

    public static RunContext withPluginConfiguration(RunContext runContext, String key, Object value) {
        return withPluginConfiguration(runContext, Map.of(key, value));
    }

    private static RunContext withPluginConfiguration(RunContext runContext, Map<String, Object> configuration) {
        ((DefaultRunContext) runContext).setPluginConfiguration(configuration);
        return runContext;
    }
}
