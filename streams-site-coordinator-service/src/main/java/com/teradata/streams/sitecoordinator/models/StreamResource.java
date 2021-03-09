package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

public class StreamResource implements  Stream{
    private String streamId;
    private StreamStatus streamStatus;
    private StreamSourceConfig sourceConfig;
    private ShreddingConfig shreddingConfig;
    private TargetTableConfDTO targetTableConf;
    private TeradataConnectionConfDTO databaseConnectionConf;
    private String controlPlaneTaskId;
    private StreamAllocationPlan streamAllocationPlan;

    @Override
    public String getId() {
        return streamId;
    }

    @Override
    public String getControlPlaneTaskId() {
        return controlPlaneTaskId;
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

    public static StreamResource from(StartStreamRequestDTO startStreamRequestDTO) {
        StreamResource streamResource = new StreamResource();
        streamResource.streamId = startStreamRequestDTO.getStreamId();
        // Control Plane task Id for Indempotency
        streamResource.controlPlaneTaskId = startStreamRequestDTO.getTaskId();

        if(startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA )
            streamResource.sourceConfig  = KafkaStreamSourceConfig.from(startStreamRequestDTO);
        else
            streamResource.sourceConfig  = KinesisStreamSourceConfig.from(startStreamRequestDTO);


        streamResource.shreddingConfig = ShreddingConfig.from(startStreamRequestDTO);

        streamResource.databaseConnectionConf = startStreamRequestDTO.getTeradataConnectionConf();
        streamResource.targetTableConf = startStreamRequestDTO.getTargetTableConf();

        streamResource.streamStatus = new StreamStatus();
        // Set the state to NEW
        streamResource.streamStatus.setCurrentState(StreamStatus.STATE.NEW);

        return  streamResource;

    }

    public void setStreamAllocationPlan(StreamAllocationPlan sap) {
        this.streamAllocationPlan = sap;
    }
}
