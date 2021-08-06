package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Provides interface for APIs to get fresh Teradata JDBC connection.
 * WARNING: No connection pooling
 *
 * @author ac250095
 */
public interface TDSqleDataSource {
    /**
     * Get a non pooled connection for the Database
     *
     * @param teradataConnectionConfDTO contains the connection configurations required to get a new connection
     * @return A fresh JDBC Connection to the TD DB
     */
    Connection getFreshConnection(TeradataConnectionConfDTO teradataConnectionConfDTO)
            throws SQLException;

    /**
     * Closes the connection
     *
     * @param connection JDBC connection
     * @throws Exception if unable to get a good connection for the Stream
     */
    void closeConnection(Connection connection);

}
