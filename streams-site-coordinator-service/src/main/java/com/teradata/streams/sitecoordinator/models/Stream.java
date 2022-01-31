package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

import java.util.Set;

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
    ErrorRecordsConfig getRecordErrorHandlingConfig();
    Set<String> getConsumeErredWorkers();
    void addConsumeErredWorker(String workerId);
    void setStreamAllocationPlan(StreamAllocationPlan streamAllocationPlan);
    String getErrorStreamId();
    ThroughputConfig getThroughputConfig();
}
