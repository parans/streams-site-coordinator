package com.teradata.streams.sitecoordinator.models;

import com.amazonaws.services.kms.model.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;

public class KinesisStreamSourceConfig extends StreamSourceConfig {
    private KinesisConnectionConfigDTO kinesisConnectionConfigDTO;
    private KinesisConsumerConfigDTO kinesisConsumerConfigDTO;

    public KinesisConnectionConfigDTO getKinesisConnectionConfigDTO() {
        return kinesisConnectionConfigDTO;
    }
    public void setKinesisConnectionConfigDTO(KinesisConnectionConfigDTO kinesisConnectionConfigDTO) {
        this.kinesisConnectionConfigDTO = kinesisConnectionConfigDTO;
    }
    public KinesisConsumerConfigDTO getKinesisConsumerConfigDTO() {
        return kinesisConsumerConfigDTO;
    }
    public void setKinesisConsumerConfigDTO(KinesisConsumerConfigDTO kinesisConsumerConfigDTO) {
        this.kinesisConsumerConfigDTO = kinesisConsumerConfigDTO;
    }
    @Override
    public void setPartitonsForWorker(Stream stream, String workerId) {
        //TODO: kinesis is currently unsupported
        throw new UnsupportedOperationException("Kinesis is not supported");
    }

    @Override
    public StreamSourceConfig copy() {
        throw new UnsupportedOperationException("Kinesis not supported");
    }

    @Override
    public SystemType getSystemType() {
        return SystemType.KINESIS;
    }

    public static StreamSourceConfig from(StartStreamRequestDTO startStreamRequestDTO) {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = new KinesisStreamSourceConfig();
        // @TODO get source system name
        kinesisStreamSourceConfig.setKinesisConnectionConfigDTO(startStreamRequestDTO.getKinesisConnectionConfig());
        kinesisStreamSourceConfig.setKinesisConsumerConfigDTO(startStreamRequestDTO.getKinesisConsumerOffsets());
        return kinesisStreamSourceConfig;
    }
}
