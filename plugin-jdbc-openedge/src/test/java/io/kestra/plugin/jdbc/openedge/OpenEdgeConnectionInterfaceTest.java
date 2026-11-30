package io.kestra.plugin.jdbc.openedge;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

@KestraTest
class OpenEdgeConnectionInterfaceTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void exposesDataDirectUrlScheme() {
        var connection = mock(OpenEdgeConnectionInterface.class, CALLS_REAL_METHODS);

        assertEquals("jdbc:datadirect:openedge", connection.getScheme());
    }

    @Test
    void acceptsDataDirectUrl() throws Exception {
        var query = Query.builder()
            .url(Property.ofValue("jdbc:datadirect:openedge://localhost:20000;databaseName=sports2000"))
            .build();

        assertEquals(
            "jdbc:datadirect:openedge://localhost:20000;databaseName=sports2000",
            query.validateUrl(runContextFactory.of())
        );
    }

    @Test
    void rejectsOtherJdbcSchemes() {
        var query = Query.builder()
            .url(Property.ofValue("jdbc:postgresql://localhost:5432/example"))
            .build();

        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> query.validateUrl(runContextFactory.of())
        );

        assertTrue(exception.getMessage().contains("jdbc:datadirect:openedge"));
    }

    @Test
    void registersDriverThroughJdbcServiceProvider() throws Exception {
        var connection = mock(OpenEdgeConnectionInterface.class, CALLS_REAL_METHODS);
        var previous = Thread.currentThread().getContextClassLoader();

        try (var classLoader = driverStubClassLoader()) {
            Thread.currentThread().setContextClassLoader(classLoader);
            var driverClass = classLoader.loadClass(OpenEdgeConnectionInterface.DRIVER_CLASS);
            try {
                connection.registerDriver();

                var isRegistered = (boolean) driverClass.getMethod("isRegistered").invoke(null);
                assertTrue(isRegistered);
            } finally {
                driverClass.getMethod("deregister").invoke(null);
            }
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    @Test
    void reportsMissingVendorDriverClearly() throws SQLException {
        var connection = mock(OpenEdgeConnectionInterface.class, CALLS_REAL_METHODS);
        var previous = Thread.currentThread().getContextClassLoader();

        try {
            Thread.currentThread().setContextClassLoader(ClassLoader.getPlatformClassLoader());

            var exception = assertThrows(SQLException.class, connection::registerDriver);

            assertTrue(exception.getMessage().contains("Progress OpenEdge JDBC driver not found"));
            assertTrue(exception.getMessage().contains("openedge.jar"));
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    private static URLClassLoader driverStubClassLoader() throws Exception {
        var classpath = System.getProperty("openedge.testDriverStubClasspath");
        var urls = Arrays.stream(classpath.split(Pattern.quote(File.pathSeparator)))
            .map(path -> Path.of(path))
            .map(Path::toUri)
            .map(uri -> {
                try {
                    return uri.toURL();
                } catch (MalformedURLException e) {
                    throw new IllegalStateException(e);
                }
            })
            .toArray(URL[]::new);

        return new URLClassLoader(urls, ClassLoader.getPlatformClassLoader());
    }
}
