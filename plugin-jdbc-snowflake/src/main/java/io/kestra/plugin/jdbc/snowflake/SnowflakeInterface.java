package io.kestra.plugin.jdbc.snowflake;

import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;
import io.swagger.v3.oas.annotations.media.Schema;

import java.net.Proxy;
import java.util.Properties;
import java.util.regex.Pattern;


public interface SnowflakeInterface extends JdbcConnectionInterface {

    /**
     * Matches a value that is a legal unquoted Snowflake identifier and therefore
     * needs no quoting (case is normalized to upper-case by the server).
     */
    Pattern SAFE_UNQUOTED_IDENTIFIER = Pattern.compile("^[A-Za-z_][A-Za-z0-9_$]*$");

    @PluginProperty(group = "advanced")
    @Schema(
        title = "Specifies the virtual warehouse to use once connected",
        description = "The specified warehouse should be an existing warehouse for which the specified default role has privileges.\n" +
            "If you need to use a different warehouse after connecting, execute the `USE WAREHOUSE` command to set a different warehouse for the session.")
    Property<String> getWarehouse();

    @PluginProperty(group = "connection")
    @Schema(
        title = "Specifies the default database to use once connected",
        description = "The specified database should be an existing database for which the specified default role has privileges.\n" +
            "If you need to use a different database after connecting, execute the `USE DATABASE` command.")
    Property<String> getDatabase();

    @PluginProperty(group = "advanced")
    @Schema(
        title = "Specifies the default schema to use for the specified database once connected",
        description = "The specified schema should be an existing schema for which the specified default role has privileges.\n" +
            "If you need to use a different schema after connecting, execute the `USE SCHEMA` command.")
    Property<String> getSchema();

    @PluginProperty(group = "advanced")
    @Schema(
        title = "Specifies the default access control role to use in the Snowflake session initiated by the driver",
        description = "The specified role should be an existing role that has already been assigned to the specified user " +
            "for the driver. If the specified role has not already been assigned to the user, the role is not used when " +
            "the session is initiated by the driver.\n" +
            "If you need to use a different role after connecting, execute the `USE ROLE` command.")
    Property<String> getRole();

    @PluginProperty(group = "connection")
    @Schema(
        title = "Private key used for Snowflake key-pair authentication",
        description = """
        Kestra supports multiple private key formats for Snowflake key-pair authentication.

        You can provide your key in any of the following formats:

        1. PKCS8 DER (base64-encoded, single-line)
        2. PEM PKCS8:
           -----BEGIN PRIVATE KEY-----
           ...
           -----END PRIVATE KEY-----

        3. PEM PKCS1 RSA:
           -----BEGIN RSA PRIVATE KEY-----
           ...
           -----END RSA PRIVATE KEY-----

        4. Multiline or single-line input (Kestra will normalize automatically)
        5. Encrypted PKCS8 (requires providing `privateKeyPassword`)

        ## Recommended format

        Snowflake recommends PKCS8.
        If your key is in PKCS1 format, Kestra will automatically convert it.

        ## Example: using a PEM PKCS8 key (recommended)
        secret('SNOWFLAKE_PRIVATE_KEY') should contain:

        -----BEGIN PRIVATE KEY-----
        MIIEvQIBADANBgkqhkiG9w0BAQEFAASC...
        ...
        -----END PRIVATE KEY-----

        ## Example: encrypted private key

        privateKey: "{{ secret('SNOWFLAKE_PRIVATE_KEY') }}"
        privateKeyPassword: "{{ secret('SNOWFLAKE_PRIVATE_KEY_PASSWORD') }}"

        ## Converting a PEM key to unencrypted PKCS8 DER (optional)

        openssl pkcs8 -topk8 -nocrypt -inform PEM -outform DER \\
          -in private_key.pem \\
          -out private_key.der

        base64 -w 0 private_key.der > private_key.base64

        You can then store the content of private_key.base64 as the Kestra secret.

        Kestra automatically detects the format and performs the necessary conversions.
        No manual header stripping or reformatting is required.
        """
    )
    Property<String> getPrivateKey();

    @PluginProperty(group = "connection")
    @Schema(
        title = "Specifies the private key password for key pair authentication and key rotation")
    Property<String> getPrivateKeyPassword();

    @PluginProperty(dynamic = true, group = "advanced")
    @Schema(
        title = "Query tag for Snowflake session tracking",
        description = "Optional string to tag queries executed within the session for monitoring and cost allocation"
    )
    Property<String> getQueryTag();

    @PluginProperty(group = "connection")
    @Schema(
        title = "HTTP proxy used by the Snowflake JDBC driver",
        description = """
            Routes the driver traffic (login, queries and stage file transfers) through an HTTP proxy, with optional Basic authentication.
            Set `type` to `HTTP`: the default `DIRECT` means no proxy. `SOCKS` is not supported.
            When set, it overrides any proxy parameter (`useProxy`, `proxyHost`, ...) present in the JDBC `url`.

            Example:
            ```yaml
            proxy:
              type: HTTP
              address: proxy.company.com
              port: 8080
              username: proxy_user
              password: "{{ secret('PROXY_PASSWORD') }}"
            ```
            """
    )
    ProxyConfiguration getProxy();

    /**
     * @deprecated use {@link #getPrivateKey()} instead
     */
    @Deprecated(since = "0.23.0", forRemoval = true)
    default void setPrivateKeyFile(Property<String> file){};

    /**
     * @deprecated use {@link #getPrivateKeyPassword()} instead
     */
    @Deprecated(since = "0.23.0", forRemoval = true)
    default void setPrivateKeyFilePassword(Property<String> pwd){};

    default void renderProperties(RunContext runContext, Properties properties) throws IllegalVariableEvaluationException {
        if (this.getWarehouse() != null) {
            var rWarehouse = runContext.render(this.getWarehouse()).as(String.class).orElseThrow();
            properties.put("warehouse", quoteIdentifierIfNeeded(rWarehouse));
        }

        if (this.getDatabase() != null) {
            var rDatabase = runContext.render(this.getDatabase()).as(String.class).orElseThrow();
            properties.put("db", quoteIdentifierIfNeeded(rDatabase));
        }

        if (this.getSchema() != null) {
            var rSchema = runContext.render(this.getSchema()).as(String.class).orElseThrow();
            properties.put("schema", quoteIdentifierIfNeeded(rSchema));
        }

        if (this.getRole() != null) {
            var rRole = runContext.render(this.getRole()).as(String.class).orElseThrow();
            properties.put("role", quoteIdentifierIfNeeded(rRole));
        }

        if (this.getPrivateKey() != null) {
            var rPrivateKey = runContext.render(this.getPrivateKey()).as(String.class).orElseThrow();
            var rPrivateKeyPassword = runContext.render(this.getPrivateKeyPassword()).as(String.class);
            var unencryptedPrivateKey = RSAKeyPairUtils.deserializePrivateKey(
                rPrivateKey,
                rPrivateKeyPassword
            );
            properties.put("privateKey", unencryptedPrivateKey);
        }

        if (this.getQueryTag() != null) {
            var rQueryTag = runContext.render(this.getQueryTag()).as(String.class).orElseThrow();
            properties.put("query_tag", rQueryTag);
        }

        renderProxy(runContext, this.getProxy(), properties);
    }

    /**
     * Maps a {@link ProxyConfiguration} to the Snowflake driver proxy properties. Driver properties are
     * per session and override the same parameters set in the JDBC URL. All of them are String-typed.
     */
    static void renderProxy(RunContext runContext, ProxyConfiguration proxy, Properties properties) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return;
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        var rAddress = runContext.render(proxy.getAddress()).as(String.class).orElse(null);

        switch (rType) {
            case SOCKS -> throw new IllegalArgumentException("Snowflake JDBC only supports HTTP proxies; set proxy.type to HTTP");
            case DIRECT -> {
                if (rAddress != null) {
                    runContext.logger().warn("proxy.address is set but proxy.type is DIRECT, no proxy will be used; set proxy.type to HTTP");
                }
                return;
            }
            case HTTP -> {
                var rPort = runContext.render(proxy.getPort()).as(Integer.class).orElse(null);
                if (rAddress == null || rAddress.isBlank() || rPort == null) {
                    throw new IllegalArgumentException("proxy.address and proxy.port are required when proxy.type is HTTP");
                }
                if (rPort < 1 || rPort > 65535) {
                    throw new IllegalArgumentException("proxy.port must be between 1 and 65535, got " + rPort);
                }

                properties.put("useProxy", "true");
                properties.put("proxyHost", rAddress);
                properties.put("proxyPort", String.valueOf(rPort));
                properties.put("proxyProtocol", "http");

                runContext.render(proxy.getUsername()).as(String.class).ifPresent(u -> properties.put("proxyUser", u));
                runContext.render(proxy.getPassword()).as(String.class).ifPresent(p -> properties.put("proxyPassword", p));
            }
        }
    }

    /**
     * Quotes an identifier-valued connection property (db, schema, warehouse, role) only when
     * the rendered value cannot be used as an unquoted Snowflake identifier.
     * <p>
     * Ordinary names such as {@code INGESTION} are returned unchanged, so their existing
     * case-normalization behavior is preserved. A value the user already quoted (starting and
     * ending with a double quote) is left untouched. Any other value (for example one containing
     * a colon like {@code INGESTION:TOPIC_ENVIRONMENT}) is wrapped in double quotes, with embedded
     * double quotes escaped as {@code ""}.
     */
    static String quoteIdentifierIfNeeded(String value) {
        if (value == null || value.isBlank()) {
            return value;
        }

        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value;
        }

        if (SAFE_UNQUOTED_IDENTIFIER.matcher(value).matches()) {
            return value;
        }

        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    @Override
    default String getScheme() {
        return "jdbc:snowflake";
    }
}
