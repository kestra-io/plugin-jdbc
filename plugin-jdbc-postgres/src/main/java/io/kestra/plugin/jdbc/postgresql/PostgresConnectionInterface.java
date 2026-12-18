package io.kestra.plugin.jdbc.postgresql;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;
import io.swagger.v3.oas.annotations.media.Schema;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;

import java.util.Locale;
import java.util.Set;

public interface PostgresConnectionInterface extends JdbcConnectionInterface {
    // pgjdbc instantiates the class named by each of these URL parameters
    Set<String> CLASS_LOADING_PARAMS = Set.of(
        "socketfactory",
        "sslfactory",
        "sslhostnameverifier",
        "sslpasswordcallback",
        "authenticationpluginclassname",
        "connectexecutor",
        "xmlfactoryfactory"
    );

    @Schema(
        title = "Is the connection SSL?"
    )
    @PluginProperty(group = "connection")
    Property<Boolean> getSsl();

    @Schema(
        title = "The SSL mode"
    )
    @PluginProperty(group = "connection")
    Property<SslMode> getSslMode();

    @Schema(
        title = "The SSL root cert",
        description = "Must be a PEM encoded certificate"
    )
    @PluginProperty(group = "connection")
    Property<String> getSslRootCert();

    @Schema(
        title = "The SSL cert",
        description = "Must be a PEM encoded certificate"
    )
    @PluginProperty(group = "connection")
    Property<String> getSslCert();

    @Schema(
        title = "The SSL key",
        description = "Must be a PEM encoded key"
    )
    @PluginProperty(group = "connection")
    Property<String> getSslKey();

    @Schema(
        title = "The SSL key password"
    )
    @PluginProperty(group = "connection")
    Property<String> getSslKeyPassword();

    enum SslMode {
        DISABLE,
        ALLOW,
        PREFER,
        REQUIRE,
        VERIFY_CA,
        VERIFY_FULL
    }

    @Override
    default String getScheme() {
        return "jdbc:postgresql";
    }

    @Override
    default String validateUrl(RunContext runContext) throws IllegalVariableEvaluationException, IllegalArgumentException {
        var url = JdbcConnectionInterface.super.validateUrl(runContext);

        var queryStart = url.indexOf('?');
        if (queryStart == -1) {
            return url;
        }

        for (var token : url.substring(queryStart + 1).split("&")) {
            var separator = token.indexOf('=');
            var name = (separator == -1 ? token : token.substring(0, separator)).trim();
            if (CLASS_LOADING_PARAMS.contains(name.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("The URL parameter `%s` is not allowed for security reasons. Remove it from the `url`, and use the `sslMode` property to control certificate validation.".formatted(name));
            }
        }

        return url;
    }
}
