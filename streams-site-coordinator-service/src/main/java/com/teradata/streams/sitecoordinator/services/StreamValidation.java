package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * StreamValidation interface
 */
public interface StreamValidation {

    void validateAccessToForeignServerTable(Stream stream) throws InvalidConfigException;

    void validateEventStreamingSystemConfig(Stream stream) throws InvalidConfigException;

    void validateColumnConfig(Stream stream) throws InvalidConfigException;

    void validateErrorTableColumnConfig(Stream stream) throws InvalidConfigException;
}
