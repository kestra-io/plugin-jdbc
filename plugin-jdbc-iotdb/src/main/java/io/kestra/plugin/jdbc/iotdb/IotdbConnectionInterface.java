package io.kestra.plugin.jdbc.iotdb;

import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.plugin.jdbc.JdbcConnectionInterface;
import io.swagger.v3.oas.annotations.media.Schema;
import org.apache.iotdb.jdbc.IoTDBDriver;

import java.sql.DriverManager;
import java.sql.SQLException;

public interface IotdbConnectionInterface extends JdbcConnectionInterface {
    @Override
    @Schema(title = "The database user's password")
    @PluginProperty(secret = true, group = "connection")
    Property<String> getPassword();

    @Override
    default String getScheme() {
        return "jdbc:iotdb";
    }

    @Override
    default void registerDriver() throws SQLException {
        if (DriverManager.drivers().noneMatch(IoTDBDriver.class::isInstance)) {
            DriverManager.registerDriver(new IoTDBDriver());
        }
    }
}
