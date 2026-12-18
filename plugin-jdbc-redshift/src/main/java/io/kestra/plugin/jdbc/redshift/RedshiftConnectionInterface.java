package io.kestra.plugin.jdbc.redshift;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;

import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

public interface RedshiftConnectionInterface extends JdbcConnectionInterface {
    // The driver loads a class, reads a file, writes files or fetches properties from a host named by each of these URL parameters, whatever the value
    Set<String> FORBIDDEN_URL_PARAMS = Set.of(
        "socketfactory",
        "sslhostnameverifier",
        "sslpasswordcallback",
        "inifile",
        "authprofile",
        "endpointurl",
        "stsendpointurl",
        "logpath"
    );

    // Exact-match values the driver ships and that are driver classes that do not start a browser or a process
    Map<String, Set<String>> ALLOWED_URL_PARAM_VALUES = Map.of(
        "sslfactory", Set.of(
            "com.amazon.redshift.ssl.LibPQFactory",
            "com.amazon.redshift.ssl.jdbc4.LibPQFactory",
            "com.amazon.redshift.ssl.DefaultJavaSSLFactory",
            "com.amazon.redshift.ssl.NonValidatingFactory",
            "org.postgresql.ssl.NonValidatingFactory"
        ),
        "plugin_name", Set.of(
            "com.amazon.redshift.plugin.OktaCredentialsProvider",
            "com.amazon.redshift.plugin.PingCredentialsProvider",
            "com.amazon.redshift.plugin.AzureCredentialsProvider",
            "com.amazon.redshift.plugin.IdpTokenAuthPlugin"
        )
    );

    // The driver reads parameters after the first question mark or semicolon, separates them with semicolons or ampersands, and the IAM form also takes them before a question mark
    Pattern URL_PARAMS_SEPARATOR = Pattern.compile("[?;&]");

    @Override
    default String getScheme() {
        return "jdbc:redshift";
    }

    @Override
    default String validateUrl(RunContext runContext) throws IllegalVariableEvaluationException, IllegalArgumentException {
        var url = JdbcConnectionInterface.super.validateUrl(runContext);

        var paramsStart = url.indexOf('?');
        var semicolon = url.indexOf(';');
        if (paramsStart == -1 || (semicolon != -1 && semicolon < paramsStart)) {
            paramsStart = semicolon;
        }
        if (paramsStart == -1) {
            return url;
        }

        for (var token : URL_PARAMS_SEPARATOR.split(url.substring(paramsStart + 1))) {
            var separator = token.indexOf('=');
            var name = (separator == -1 ? token : token.substring(0, separator)).trim();
            var key = name.toLowerCase(Locale.ENGLISH);
            if (FORBIDDEN_URL_PARAMS.contains(key)) {
                throw new IllegalArgumentException("The URL parameter `%s` is not allowed for security reasons. Remove it from the `url`.".formatted(name));
            }

            var allowedValues = ALLOWED_URL_PARAM_VALUES.get(key);
            if (allowedValues != null) {
                var value = separator == -1 ? "" : URLDecoder.decode(token.substring(separator + 1), StandardCharsets.UTF_8);
                if (!allowedValues.contains(value)) {
                    throw new IllegalArgumentException("The value of the URL parameter `%s` is not allowed for security reasons. Use one of the driver classes %s or remove it from the `url`.".formatted(name, allowedValues.stream().sorted().toList()));
                }
            }
        }

        return url;
    }
}
