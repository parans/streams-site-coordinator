package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.*;

public class KafkaStreamSourceConfig extends StreamSourceConfig {
    private static StartStreamRequestDTO.SystemType sourceSystemType = StartStreamRequestDTO.SystemType.KAFKA;

    private KafkaConnectionConfigDTO kafkaConnectionConfigDTO;
    private KafkaConsumerConfigDTO kafkaConsumerConfigDTO;
    
    public KafkaConnectionConfigDTO getKafkaConnectionConfigDTO() {
        return kafkaConnectionConfigDTO;
    }

    public void setKafkaConnectionConfigDTO(KafkaConnectionConfigDTO kafkaConnectionConfigDTO) {
        this.kafkaConnectionConfigDTO = kafkaConnectionConfigDTO;
    }

    public KafkaConsumerConfigDTO getKafkaConsumerConfigDTO() {
        return kafkaConsumerConfigDTO;
    }

    public void setKafkaConsumerConfigDTO(KafkaConsumerConfigDTO kafkaConsumerConfigDTO) {
        this.kafkaConsumerConfigDTO = kafkaConsumerConfigDTO;
    }
}
