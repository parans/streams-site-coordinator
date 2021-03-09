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

    public static Stream from(StartStreamRequestDTO startStreamRequestDTO) {
        StreamResource streamModel = new StreamResource();
        streamModel.streamId = startStreamRequestDTO.getStreamId();
        // Control Plane task Id for Indempotency
        streamModel.controlPlaneTaskId = startStreamRequestDTO.getTaskId();

        if(startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA )
            streamModel.sourceConfig  = KafkaStreamSourceConfig.from(startStreamRequestDTO);
        else
            streamModel.sourceConfig  = KinesisStreamSourceConfig.from(startStreamRequestDTO);


        streamModel.shreddingConfig = ShreddingConfig.from(startStreamRequestDTO);

        streamModel.databaseConnectionConf = startStreamRequestDTO.getTeradataConnectionConf();
        streamModel.targetTableConf = startStreamRequestDTO.getTargetTableConf();

        streamModel.streamStatus = new StreamStatus();
        // Set the state to NEW
        streamModel.streamStatus.setCurrentState(StreamStatus.STATE.NEW);

        return  streamModel;

    }
}
