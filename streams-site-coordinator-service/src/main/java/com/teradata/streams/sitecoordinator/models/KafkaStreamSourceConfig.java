package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.*;

public class KafkaStreamSourceConfig extends StreamSourceConfig {
    private static StartStreamRequestDTO.SystemType sourceSystemType = StartStreamRequestDTO.SystemType.KAFKA;

    public KafkaStreamSourceConfig() {
        setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
    }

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
    public  static  KafkaStreamSourceConfig from(StartStreamRequestDTO startStreamRequestDTO){
        KafkaStreamSourceConfig kafkaStreamSourceConfig = new KafkaStreamSourceConfig();
        kafkaStreamSourceConfig.setSourceName(startStreamRequestDTO.getKafkaConnectionConfig().getSystemName());
        kafkaStreamSourceConfig.setKafkaConnectionConfigDTO(startStreamRequestDTO.getKafkaConnectionConfig());
        kafkaStreamSourceConfig.setKafkaConsumerConfigDTO(startStreamRequestDTO.getKafkaConsumerConfig());
        return  kafkaStreamSourceConfig;
    }
}
