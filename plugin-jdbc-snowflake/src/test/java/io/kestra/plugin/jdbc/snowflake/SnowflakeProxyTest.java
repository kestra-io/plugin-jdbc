package io.kestra.plugin.jdbc.snowflake;

import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetAddress;
import java.net.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;

@KestraTest
class SnowflakeProxyTest {
    private static final String PROXY_USER = "proxy_user";
    private static final String PROXY_PASSWORD = "proxy_pass";
    private static final String HOST = "fakeaccount.snowflakecomputing.com";

    @Inject
    private RunContextFactory runContextFactory;

    private ServerSocket server;
    private final List<String> authenticatedConnects = new CopyOnWriteArrayList<>();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();

    @BeforeEach
    void startProxy() throws IOException {
        server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        var acceptor = new Thread(() -> {
            while (!server.isClosed()) {
                try {
                    var socket = server.accept();
                    sockets.add(socket);
                    Thread.ofVirtual().start(() -> serve(socket));
                } catch (IOException e) {
                    return;
                }
            }
        });
        acceptor.setDaemon(true);
        acceptor.start();
    }

    @AfterEach
    void stopProxy() throws IOException {
        server.close();
        for (var socket : sockets) {
            socket.close();
        }
    }

    // Answers 407 until a CONNECT carries the expected credentials; the client may retry on the same or a new socket.
    private void serve(Socket socket) {
        var expected = "Basic " + Base64.getEncoder().encodeToString((PROXY_USER + ":" + PROXY_PASSWORD).getBytes(StandardCharsets.UTF_8));
        try (socket) {
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            var out = socket.getOutputStream();
            String requestLine;
            while ((requestLine = reader.readLine()) != null) {
                String auth = null;
                String line;
                while ((line = reader.readLine()) != null && !line.isEmpty()) {
                    if (line.regionMatches(true, 0, "Proxy-Authorization:", 0, 20)) {
                        auth = line.substring(20).trim();
                    }
                }
                if (requestLine.startsWith("CONNECT ") && expected.equals(auth)) {
                    authenticatedConnects.add(requestLine.split(" ")[1]);
                    return;
                }
                out.write(("HTTP/1.1 407 Proxy Authentication Required\r\n"
                    + "Proxy-Authenticate: Basic realm=\"test\"\r\n"
                    + "Content-Length: 0\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1));
                out.flush();
            }
        } catch (IOException ignored) {
            // client closed the connection
        }
    }

    private ProxyConfiguration proxyConfiguration() {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(server.getLocalPort()))
            .username(Property.ofValue(PROXY_USER))
            .password(Property.ofValue(PROXY_PASSWORD))
            .build();
    }

    private void awaitAuthenticatedConnect() throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (authenticatedConnects.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(50);
        }
    }

    @Test
    void queryConnectsThroughAuthenticatedProxy() throws Exception {
        var query = Query.builder()
            .url(Property.ofValue("jdbc:snowflake://" + HOST))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("password"))
            .proxy(proxyConfiguration())
            .build();

        var properties = query.connectionProperties(runContextFactory.of(Map.of()));
        properties.put("loginTimeout", "5");
        properties.put("networkTimeout", "5000");
        properties.put("maxHttpRetries", "1");

        query.registerDriver();
        try (var ignored = DriverManager.getConnection("jdbc:snowflake://" + HOST, properties)) {
            // the tunnel leads nowhere, only the proxy log matters
        } catch (Exception expected) {
            // expected: no real Snowflake behind the proxy
        }

        awaitAuthenticatedConnect();
        assertThat(authenticatedConnects, hasItem(HOST + ":443"));
    }

    @Test
    void triggerForwardsProxyToQuery() throws Exception {
        var trigger = Trigger.builder()
            .id("snowflake-proxy-" + System.nanoTime())
            .type(Trigger.class.getName())
            .url(Property.ofValue("jdbc:snowflake://" + HOST + "?loginTimeout=5&networkTimeout=5000&maxHttpRetries=1"))
            .username(Property.ofValue("user"))
            .password(Property.ofValue("password"))
            .sql(Property.ofValue("SELECT 1"))
            .proxy(proxyConfiguration())
            .build();

        try {
            trigger.runQuery(runContextFactory.of(Map.of()));
        } catch (Exception expected) {
            // expected: no real Snowflake behind the proxy
        }

        awaitAuthenticatedConnect();
        assertThat(authenticatedConnects.isEmpty(), is(false));
        assertThat(authenticatedConnects, hasItem(HOST + ":443"));
    }
}
