package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class SystemMetadataServiceImpl implements SystemMetadataService {

    @Override
    public List<String> getSqleTables(TeradataConnectionConfDTO connectionConf, String databaseName) {
        throw new UnsupportedOperationException("Operation not supported");
    }
}
