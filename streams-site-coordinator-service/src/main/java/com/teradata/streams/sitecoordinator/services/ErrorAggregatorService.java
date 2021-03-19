package com.teradata.streams.sitecoordinator.services;

import java.util.List;

import com.teradata.streams.sitecoordinator.dto.worker.ErrorDefinitionDTO;

public interface ErrorAggregatorService {

    void reportError(final String streamId, List<ErrorDefinitionDTO> errorDefinitionList);
}
