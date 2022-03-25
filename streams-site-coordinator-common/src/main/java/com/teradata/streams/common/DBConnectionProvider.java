package com.teradata.streams.common;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Database connection provider interface
 */
public interface DBConnectionProvider {

    Connection getConnection(final String url) throws SQLException;

    Connection getConnection(final String url, final String username, final String password) throws SQLException;
}
