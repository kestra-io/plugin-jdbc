package io.kestra.plugin.jdbc.snowflake;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.net.Proxy;
import java.util.Map;
import java.util.Properties;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.hasKey;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class SnowflakeInterfaceTest {
    @Inject
    private RunContextFactory runContextFactory;

    // --- quoteIdentifierIfNeeded (Fix B core logic, no infra needed) ---

    @Test
    void ordinaryIdentifierIsLeftUnquoted() {
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("INGESTION"), is("INGESTION"));
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("mydb"), is("mydb"));
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("_private$1"), is("_private$1"));
    }

    @Test
    void specialCharacterIdentifierIsQuoted() {
        assertThat(
            SnowflakeInterface.quoteIdentifierIfNeeded("INGESTION:TOPIC_ENVIRONMENT"),
            is("\"INGESTION:TOPIC_ENVIRONMENT\"")
        );
        // a leading digit is not a legal unquoted identifier
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("1db"), is("\"1db\""));
        // spaces require quoting
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("my db"), is("\"my db\""));
    }

    @Test
    void alreadyQuotedIdentifierIsLeftUnchanged() {
        assertThat(
            SnowflakeInterface.quoteIdentifierIfNeeded("\"INGESTION:TOPIC_ENVIRONMENT\""),
            is("\"INGESTION:TOPIC_ENVIRONMENT\"")
        );
    }

    @Test
    void embeddedDoubleQuotesAreEscaped() {
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("a\"b:c"), is("\"a\"\"b:c\""));
    }

    @Test
    void blankOrNullValueIsLeftUnchanged() {
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded(""), is(""));
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded("   "), is("   "));
        assertThat(SnowflakeInterface.quoteIdentifierIfNeeded(null), is((String) null));
    }

    // --- renderProperties (Fix B end-to-end at the Properties level, as verified in the issue) ---

    @Test
    void renderPropertiesQuotesColonDatabaseButNotOrdinaryNames() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        Query query = Query.builder()
            .url(Property.ofValue("jdbc:snowflake://acme.snowflakecomputing.com"))
            .warehouse(Property.ofValue("COMPUTE_WH"))
            .database(Property.ofValue("INGESTION:TOPIC_ENVIRONMENT"))
            .schema(Property.ofValue("PUBLIC"))
            .role(Property.ofValue("MY:ROLE"))
            .build();

        Properties properties = new Properties();
        query.renderProperties(runContext, properties);

        assertThat(properties.get("warehouse"), is("COMPUTE_WH"));
        assertThat(properties.get("db"), is("\"INGESTION:TOPIC_ENVIRONMENT\""));
        assertThat(properties.get("schema"), is("PUBLIC"));
        assertThat(properties.get("role"), is("\"MY:ROLE\""));
    }

    @Test
    void renderPropertiesOmitsUnsetIdentifiers() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of());

        Query query = Query.builder()
            .url(Property.ofValue("jdbc:snowflake://acme.snowflakecomputing.com"))
            .database(Property.ofValue("MYDB"))
            .build();

        Properties properties = new Properties();
        query.renderProperties(runContext, properties);

        assertThat(properties.get("db"), is("MYDB"));
        assertThat(properties, not(hasKey("schema")));
        assertThat(properties, not(hasKey("role")));
    }

    @Test
    void renderPropertiesLeavesBlankRenderedValueUnquoted() throws Exception {
        RunContext runContext = runContextFactory.of(Map.of("vars", Map.of("schema", "")));

        Query query = Query.builder()
            .url(Property.ofValue("jdbc:snowflake://acme.snowflakecomputing.com"))
            .database(Property.ofValue("MYDB"))
            .schema(Property.ofExpression("{{ vars.schema }}"))
            .build();

        Properties properties = new Properties();
        query.renderProperties(runContext, properties);

        assertThat(properties.get("db"), is("MYDB"));
        assertThat(properties.get("schema"), is(""));
    }

    private Properties renderProxy(ProxyConfiguration proxy) throws Exception {
        var query = Query.builder()
            .url(Property.ofValue("jdbc:snowflake://acme.snowflakecomputing.com"))
            .proxy(proxy)
            .build();
        var properties = new Properties();
        query.renderProperties(runContextFactory.of(Map.of()), properties);
        return properties;
    }

    @Test
    void proxyAbsentSetsNoProxyKeys() throws Exception {
        var properties = renderProxy(null);

        assertThat(properties, not(hasKey("useProxy")));
        assertThat(properties, not(hasKey("proxyHost")));
    }

    @Test
    void proxyDirectSetsNoProxyKeys() throws Exception {
        var properties = renderProxy(ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.DIRECT))
            .address(Property.ofValue("proxy.local"))
            .port(Property.ofValue(8080))
            .build());

        assertThat(properties, not(hasKey("useProxy")));
        assertThat(properties, not(hasKey("proxyHost")));
        assertThat(properties, not(hasKey("proxyPort")));
    }

    @Test
    void proxyHttpWithCredentialsSetsAllKeys() throws Exception {
        var properties = renderProxy(ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.local"))
            .port(Property.ofValue(8080))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("secret"))
            .build());

        assertThat(properties.get("useProxy"), is("true"));
        assertThat(properties.get("proxyHost"), is("proxy.local"));
        assertThat(properties.get("proxyPort"), is("8080"));
        assertThat(properties.get("proxyProtocol"), is("http"));
        assertThat(properties.get("proxyUser"), is("user"));
        assertThat(properties.get("proxyPassword"), is("secret"));
    }

    @Test
    void proxyTemplatedFieldsAreRendered() throws Exception {
        var properties = renderProxy(ProxyConfiguration.builder()
            .type(Property.ofExpression("{{ 'HTTP' }}"))
            .address(Property.ofExpression("{{ 'proxy.local' }}"))
            .port(Property.ofExpression("{{ 8080 }}"))
            .username(Property.ofExpression("{{ 'user' }}"))
            .password(Property.ofExpression("{{ 'secret' }}"))
            .build());

        assertThat(properties.get("useProxy"), is("true"));
        assertThat(properties.get("proxyHost"), is("proxy.local"));
        assertThat(properties.get("proxyPort"), is("8080"));
        assertThat(properties.get("proxyUser"), is("user"));
        assertThat(properties.get("proxyPassword"), is("secret"));
    }

    @Test
    void proxyHttpWithoutCredentialsSetsNoAuthKeys() throws Exception {
        var properties = renderProxy(ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.local"))
            .port(Property.ofValue(3128))
            .build());

        assertThat(properties.get("proxyPort"), is("3128"));
        assertThat(properties, not(hasKey("proxyUser")));
        assertThat(properties, not(hasKey("proxyPassword")));
    }

    @Test
    void proxySocksIsRejected() {
        var proxy = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.SOCKS))
            .address(Property.ofValue("proxy.local"))
            .port(Property.ofValue(1080))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> renderProxy(proxy));
        assertThat(e.getMessage(), containsString("only supports HTTP proxies"));
    }

    @Test
    void proxyHttpRequiresAddressAndPort() {
        var noPort = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.local"))
            .build();
        var noAddress = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .port(Property.ofValue(8080))
            .build();

        assertThat(assertThrows(IllegalArgumentException.class, () -> renderProxy(noPort)).getMessage(), containsString("required"));
        assertThat(assertThrows(IllegalArgumentException.class, () -> renderProxy(noAddress)).getMessage(), containsString("required"));
    }

    @Test
    void proxyHttpPortOutOfRangeIsRejected() {
        var proxy = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("proxy.local"))
            .port(Property.ofValue(70000))
            .build();

        assertThat(assertThrows(IllegalArgumentException.class, () -> renderProxy(proxy)).getMessage(), containsString("between 1 and 65535"));
    }
}
