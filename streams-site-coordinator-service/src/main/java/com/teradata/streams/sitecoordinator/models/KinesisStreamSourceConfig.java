package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;

public class KinesisStreamSourceConfig extends StreamSourceConfig {

    private KinesisConnectionConfigDTO kinesisConnectionConfigDTO;
    private KinesisConsumerConfigDTO kinesisConsumerConfigDTO;

    public KinesisStreamSourceConfig() {
        setSourceSystemType(StartStreamRequestDTO.SystemType.KINESIS);
    }

    public static StreamSourceConfig from(StartStreamRequestDTO startStreamRequestDTO) {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = new KinesisStreamSourceConfig();
        // @TODO get source system name
        kinesisStreamSourceConfig.setSourceName(startStreamRequestDTO.getKinesisConnectionConfig()
                .getProperties().getOrDefault("sourceSystemName", "notKnown"));
        kinesisStreamSourceConfig.setKinesisConnectionConfigDTO(startStreamRequestDTO.getKinesisConnectionConfig());
        kinesisStreamSourceConfig.setKinesisConsumerConfigDTO(startStreamRequestDTO.getKinesisConsumerConfig());
        return kinesisStreamSourceConfig;
    }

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
}
