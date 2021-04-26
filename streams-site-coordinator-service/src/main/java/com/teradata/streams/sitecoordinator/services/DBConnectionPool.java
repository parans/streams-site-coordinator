package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.models.Stream;

import java.sql.Connection;

/**
 * Manages a Pool of connections one per stream for the Site
 */
public interface DBConnectionPool {
    /**
     * Gets a reusable Connection from Connection pool
     * - Provides a cached connection
     * - validates connection before offering
     * - Closes idle connections after a default timeout of 5 minutes
     *
     * @param stream The Stream for which this connection is requested for
     * @return Valid JDBC Connection
     * @throws Exception if unable to get a good connection for the Stream
     */
    Connection getJDBCConnection(Stream stream) throws Exception;
    
    /**
     * 
     * @param connection
     */
    void release(Stream stream, Connection connection);

    /**
     * Get a non pooled connection for the Database
     * @param streamId used for logging purposes
     * @param teradataConnectionConfDTO  Connection Parameters
     * @return A fresh JDBC Connection to the TD
     * @throws Exception if connection can not be created
     */
    Connection getFreshJDBCConnection(String streamId,
                                      TeradataConnectionConfDTO teradataConnectionConfDTO) throws Exception ;
    }
