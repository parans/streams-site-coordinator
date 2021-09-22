package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;
import com.teradata.streams.sitecoordinator.util.JsonUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;


public class KinesisStreamSourceConfig extends StreamSourceConfig {
    private static final Logger logger = LoggerFactory.getLogger(KinesisStreamSourceConfig.class);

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
        getKinesisConsumerConfigDTO().setShardSequenceNumbers(fetchPartitionListForWorker(stream, workerId));
    }

    @Override
    public String getTopicName() {
        return kinesisConsumerConfigDTO.getStreamName();
    }

    @Override
    public StreamSourceConfig copy() {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = null;
        try {
            byte[] kinesisConnectionConfig = JsonUtil.serializeAsBytes(this.getKinesisConnectionConfigDTO());
            byte[] kinesisConsumerConfig = JsonUtil.serializeAsBytes(this.getKinesisConsumerConfigDTO());
            kinesisStreamSourceConfig = new KinesisStreamSourceConfig();
            kinesisStreamSourceConfig.setKinesisConnectionConfigDTO(JsonUtil.deserialize(kinesisConnectionConfig,
                    KinesisConnectionConfigDTO.class));
            kinesisStreamSourceConfig.setKinesisConsumerConfigDTO(JsonUtil.deserialize(kinesisConsumerConfig,
                    KinesisConsumerConfigDTO.class));
        } catch (IOException e) {
            logger.error("Kinesis stream source config clone failed: ", e);
        }
        return kinesisStreamSourceConfig;
    }

    @Override
    public SystemType getSystemType() {
        return SystemType.KINESIS;
    }

    public static StreamSourceConfig from(StartStreamRequestDTO startStreamRequestDTO) {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = new KinesisStreamSourceConfig();
        // @TODO get source system name
        kinesisStreamSourceConfig.setKinesisConnectionConfigDTO(startStreamRequestDTO.getKinesisConnectionConfig());
        kinesisStreamSourceConfig.setKinesisConsumerConfigDTO(startStreamRequestDTO.getKinesisConsumerConfig());
        return kinesisStreamSourceConfig;
    }
}
