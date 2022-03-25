package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.common.DBConnectionProvider;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

/**
 * JdbcConnectionProvider returns Jdbc connection\
 */
public class JdbcConnectionProvider implements DBConnectionProvider {

    @Override
    public Connection getConnection(final String url) throws SQLException {
        return DriverManager.getConnection(url);
    }

    @Override
    public Connection getConnection(final String url, final String username, final String password) throws SQLException {
        return DriverManager.getConnection(url, username, password);
    }
}
