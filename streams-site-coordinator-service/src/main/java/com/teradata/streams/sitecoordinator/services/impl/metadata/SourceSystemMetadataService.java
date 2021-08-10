package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;

import java.io.IOException;
import java.util.List;
import java.util.Map;

public interface SourceSystemMetadataService {

    List<String> getTopics(String credentials, Map<String, String> queryParams)
            throws IOException, InvalidConfigException;
}
