package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.ThroughputConfigDTO;

public class StreamResource implements Stream {
    public static final String ERROR_STREAM_PREFIX = "err-";
    
    private String streamId;
    private String errorStreamId;
    private StreamStatus streamStatus;
    private StreamSourceConfig sourceConfig;
    private ShreddingConfig shreddingConfig;
    private TargetTableConfDTO targetTableConf;
    private TeradataConnectionConfDTO databaseConnectionConf;
    private String managementPlaneTaskId;
    private StreamAllocationPlan streamAllocationPlan;
    private ErrorRecordsConfig recordErrorHandlingConfig;
    private ThroughputConfig throughputConfig;

    @Override
    public String getId() {
        return streamId;
    }

    @Override
    public String getManagementPlaneTaskId() {
        return managementPlaneTaskId;
    }

    public void setId(String streamId) {
        this.streamId = streamId;
    }

    @Override
    public StreamSourceConfig getSourceConfig() {
        return sourceConfig;
    }

    @Override
    public ShreddingConfig getShreddingConfig() {
        return shreddingConfig;
    }

    @Override
    public TeradataConnectionConfDTO getDatabaseConnectionConf() {
        return databaseConnectionConf;
    }

    @Override
    public TargetTableConfDTO getTargetTableConf() {
        return targetTableConf;
    }

    @Override
    public StreamStatus getStreamStatus() {
        return streamStatus;
    }

    @Override
    public StreamAllocationPlan getStreamAllocationPlan() {
        return streamAllocationPlan;
    }

    @Override
    public ErrorRecordsConfig getRecordErrorHandlingConfig() {
        return recordErrorHandlingConfig;
    }

    public StreamResource() {
    }

    public StreamResource(StartStreamRequestDTO startStreamRequestDTO) {
        this.streamId = startStreamRequestDTO.getStreamId();
        this.errorStreamId = ERROR_STREAM_PREFIX.concat(streamId);
        if(startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA ){
            this.sourceConfig  = KafkaStreamSourceConfig.from(startStreamRequestDTO);
        }
        else {
            this.sourceConfig  = KinesisStreamSourceConfig.from(startStreamRequestDTO);
        }
        this.shreddingConfig = ShreddingConfig.from(startStreamRequestDTO);
        this.targetTableConf = startStreamRequestDTO.getTargetTableConf();
        this.databaseConnectionConf = startStreamRequestDTO.getTeradataConnectionConf();
        this.managementPlaneTaskId = startStreamRequestDTO.getTaskId();
        if(startStreamRequestDTO.getRecordErrorHandlingConfig() !=null &&
                startStreamRequestDTO.getRecordErrorHandlingConfig().getErrorTableName() != null) {
            this.recordErrorHandlingConfig = new ErrorRecordsConfig(startStreamRequestDTO.getRecordErrorHandlingConfig());
        }
        this.streamStatus = new StreamStatus();
        this.streamAllocationPlan = null;
        this.throughputConfig = ThroughputConfig.from(startStreamRequestDTO.getThroughputConfig());
    }

    @Override
    public void setStreamAllocationPlan(StreamAllocationPlan sap) {
        this.streamAllocationPlan = sap;
    }

    @Override
    public String getErrorStreamId() {
        return errorStreamId;
    }

    @Override
    public ThroughputConfig getThroughputConfig() {
        return throughputConfig;
    }
}
