package com.ddtek.jdbc.openedge;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;
import java.util.logging.Logger;

public final class OpenEdgeDriver implements Driver {
    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        return null;
    }

    @Override
    public boolean acceptsURL(String url) {
        return url != null && url.startsWith("jdbc:datadirect:openedge:");
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
        return 1;
    }

    @Override
    public int getMinorVersion() {
        return 0;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }

    public static boolean isRegistered() {
        return DriverManager.drivers().anyMatch(driver -> driver.getClass() == OpenEdgeDriver.class);
    }

    public static void deregister() throws SQLException {
        for (var driver : DriverManager.drivers()
            .filter(candidate -> candidate.getClass() == OpenEdgeDriver.class)
            .toList()) {
            DriverManager.deregisterDriver(driver);
        }
    }
}
