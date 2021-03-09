package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamModel;

import java.sql.Connection;

/**
 * Gets a reusable Connection from Connection pool
 * - Provides a cached connection
 * - validates connection before offering
 * - Closes idle connections after a default timeout of 5 minutes
 *
 * @author av250051
 */
public interface DBConnectionPool {
    /**
     *
     * @param stream The Stream for which this connection is requested for
     * @return Valid JDBC Connection
     * @throws Exception if unable to get a good connection for the Stream
     */
    Connection getJDBCConnection(Stream stream) throws Exception;

}
