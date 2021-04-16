package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

/**
 * Provides the internal state of Stream along with all the configuration
 * @author  av250051
 */
public interface Stream {
    String getId();
    String getManagementPlaneTaskId();
    StreamSourceConfig getSourceConfig();
    ShreddingConfig getShreddingConfig();
    TeradataConnectionConfDTO getDatabaseConnectionConf();
    TargetTableConfDTO getTargetTableConf();
    StreamStatus getStreamStatus();
    StreamAllocationPlan getStreamAllocationPlan();
    RecordErrorHandlingConfigDTO getRecordErrorHandlingConfig();
    void setStreamAllocationPlan(StreamAllocationPlan streamAllocationPlan);
}
