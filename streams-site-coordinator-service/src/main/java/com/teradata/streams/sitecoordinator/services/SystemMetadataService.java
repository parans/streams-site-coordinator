package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * Provides interface for APIs to get source/target system metadata.
 * @author  ac250095
 */
public interface SystemMetadataService {
    /**
     * Gets all the tables from the target Teradata SQLE system database.
     */
    List<String> getSqleTables(TeradataConnectionConfDTO connectionConf, String databaseName);

    /**
     * Gets all the topics from streaming event system.
     */
    List<String> getTopics(String credentials, Map<String, String> queryParams)
            throws InvalidConfigException, IOException;

    List<String> getSqleDatabases(TeradataConnectionConfDTO teradataConnectionConfDTO);
}
