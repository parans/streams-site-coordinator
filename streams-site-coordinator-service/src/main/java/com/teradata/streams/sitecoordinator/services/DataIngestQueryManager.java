package com.teradata.streams.sitecoordinator.services;

import java.sql.Connection;

import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.IngestQueryStatus;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * Database Ingest Service is responsible for creating and executing the
 * - executing the Select Insert sequence and then
 * - updating the Control Plane with commit Sequence Ids for various partitions/shards in source stream
 *
 * with the
 * @author av250051
 */
public interface DataIngestQueryManager {
    /**
     * This Method is invoked on a Scheduled Basis
     * Implements Select Insert *
     * @param stream Stream
     * @throws  IngestExecutionException On failure to complete the SQL query and/or control plane update
     *
     */
    IngestQueryStatus executeIngestQuery(Stream stream, Connection connection) throws IngestExecutionException,
            InvalidConfigException;

}
