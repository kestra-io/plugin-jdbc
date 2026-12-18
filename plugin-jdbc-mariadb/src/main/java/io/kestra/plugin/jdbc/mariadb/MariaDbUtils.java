package io.kestra.plugin.jdbc.mariadb;

import io.micronaut.http.uri.UriBuilder;
import org.mariadb.jdbc.Configuration;

import java.net.URI;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Properties;
import java.util.stream.Collectors;

public abstract class MariaDbUtils {
    static final String INPUT_FILE_UNSUPPORTED = "The `inputFile` property is no longer supported because LOAD DATA LOCAL INFILE is disabled for security reasons. Use `io.kestra.plugin.jdbc.mysql.Query` with `inputFile` or `io.kestra.plugin.jdbc.mysql.Batch` instead.";

    private static final String ALLOW_LOCAL_INFILE = "allowLocalInfile";

    protected static Properties createMariaDbProperties(Properties props, boolean isMultiQuery) throws SQLException {
        var url = URI.create((String) props.get("jdbc.url"));
        url = URI.create(url.getSchemeSpecificPart());

        var builder = UriBuilder.of(url);

        // By default, ResultSets are completely retrieved and stored in memory.
        builder.replaceQueryParam("useCursorFetch", true);

        builder.scheme("jdbc:mariadb");

        if (isMultiQuery) {
            builder.queryParam("allowMultiQueries", true);
        }

        props.put("jdbc.url", withoutAllowLocalInfile(builder.build().toString()));
        // the driver enables LOCAL INFILE by default and URL parameters take precedence over properties
        props.put(ALLOW_LOCAL_INFILE, "false");

        // fail closed if the driver still enables it, e.g. through an option alias added in a newer version
        if (Configuration.parse((String) props.get("jdbc.url"), props).allowLocalInfile()) {
            throw new IllegalArgumentException("LOAD DATA LOCAL INFILE cannot be enabled for security reasons. Remove the option that enables it from the `url`.");
        }

        return props;
    }

    private static String withoutAllowLocalInfile(String url) {
        var queryStart = url.indexOf('?');
        if (queryStart < 0) {
            return url;
        }

        var query = Arrays.stream(url.substring(queryStart + 1).split("&"))
            .filter(param -> !param.split("=", 2)[0].equalsIgnoreCase(ALLOW_LOCAL_INFILE))
            .collect(Collectors.joining("&"));

        return query.isEmpty() ? url.substring(0, queryStart) : url.substring(0, queryStart + 1) + query;
    }
}
