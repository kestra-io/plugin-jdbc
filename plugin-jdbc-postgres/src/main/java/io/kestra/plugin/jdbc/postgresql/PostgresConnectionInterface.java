package io.kestra.plugin.jdbc.postgresql;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;
import io.swagger.v3.oas.annotations.media.Schema;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.Set;

public interface PostgresConnectionInterface extends JdbcConnectionInterface {
    // pgjdbc instantiates the class named by each of these URL parameters
    Set<String> CLASS_LOADING_PARAMS = Set.of(
        "socketfactory",
        "sslhostnameverifier",
        "sslpasswordcallback",
        "authenticationpluginclassname",
        "connectexecutor",
        "xmlfactoryfactory"
    );

    // exact match only: SingleCertValidatingFactory would read files and env vars from `sslfactoryarg`
    List<String> ALLOWED_SSL_FACTORIES = List.of(
        "org.postgresql.ssl.LibPQFactory",
        "org.postgresql.ssl.DefaultJavaSSLFactory",
        "org.postgresql.ssl.NonValidatingFactory"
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
            var lowerName = name.toLowerCase(Locale.ROOT);
            if ("sslfactory".equals(lowerName)) {
                // pgjdbc URL-decodes values, so compare the decoded one
                var value = separator == -1 ? "" : URLDecoder.decode(token.substring(separator + 1), StandardCharsets.UTF_8).trim();
                if (!ALLOWED_SSL_FACTORIES.contains(value)) {
                    throw new IllegalArgumentException("The URL parameter `%s` only accepts one of: %s. Remove it from the `url` or use one of these values.".formatted(name, String.join(", ", ALLOWED_SSL_FACTORIES)));
                }
            } else if (CLASS_LOADING_PARAMS.contains(lowerName)) {
                throw new IllegalArgumentException("The URL parameter `%s` is not allowed for security reasons. Remove it from the `url`.".formatted(name));
            }
        }

        return url;
    }
}
