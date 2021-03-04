package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;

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
}
