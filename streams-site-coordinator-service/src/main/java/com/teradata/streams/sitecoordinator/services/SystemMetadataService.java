package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

import java.util.List;

/**
 * Provides interface for APIs to get source/target system metadata.
 * @author  ac250095
 */
public interface SystemMetadataService {
    /**
     * Gets all the tables from the target Teradata SQLE system database.
     */
    List<String> getSqleTables(TeradataConnectionConfDTO connectionConf, String databaseName);
}
