package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.ListShardsRequest;
import com.amazonaws.services.kinesis.model.ListShardsResult;
import com.amazonaws.services.kinesis.model.ListStreamsResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKinesisConfigException;
import com.teradata.streams.sitecoordinator.models.KinesisStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class KinesisLookupService implements EventStreamingSystemService {
    private static final Logger logger = LoggerFactory.getLogger(KinesisLookupService.class);

    @Value("${streams.customer-id:CUSTOMER-ID}")
    private String externalId;

    public void validateConfig(Stream stream) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        List<String> partitionList = getTopicPartitionList(kinesisStreamSourceConfig);
        logger.info("Validated Kinesis Config - topic: {}, partitionCount: {}", kinesisConsumerConfig.getStreamName(),
                partitionList.size());

        updateOffsets(stream.getSourceConfig());

        kinesisConsumerConfig.getShardSequenceNumbers().stream().forEach(partitionOffsetsDTO -> {
            stream.getStreamStatus().updateLastCommittedOffsets(partitionOffsetsDTO.getPartition(),
                    partitionOffsetsDTO.getStartOffset());
        });

    }

    public List<String> getTopics(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        logger.info("getTopics() begin");
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) streamSourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();

        try {
            AmazonKinesis kinesisClient = getKinesisClient(kinesisConnectionConfig);
            ListStreamsResult listStreamsResult = kinesisClient.listStreams();
            return listStreamsResult.getStreamNames();

        } catch (AWSAssumeRoleException ex) {
            logger.error("Could not assume role.", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.ASSUME_ROLE_ERROR_MESSAGE,
                    kinesisConnectionConfig.getRoleArn());

            throw new InvalidKinesisConfigException(errorMessage);
        }
    }

    public void updateOffsets(StreamSourceConfig sourceConfig) throws InvalidConfigException {
        logger.info("updateOffsets beging for Kinesis");
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) sourceConfig;
        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();
        String streamName = kinesisConsumerConfigDTO.getStreamName();
        Map<String, PartitionOffsetsDTO> partitionOffsetsDTOMap =
                kinesisConsumerConfigDTO.getShardSequenceNumbers() != null ?
                        kinesisConsumerConfigDTO
                                .getShardSequenceNumbers()
                                .stream()
                                .collect(Collectors.toMap(
                                        PartitionOffsetsDTO::getPartition,
                                        e -> e
                                ))
                        : new HashMap<>();

        List<String> partitionList = getTopicPartitionList(sourceConfig);
        // TODO: This logic will no longer requied when we implement resharding for decreasing shards
        if (!partitionOffsetsDTOMap.isEmpty()) {
            for (String partitionId : partitionOffsetsDTOMap.keySet()) {
                if (!partitionList.contains(partitionId)) {
                    String errorMessage = String.format("Invalid input partition %s for stream %s", partitionId,
                            streamName);
                    logger.error(errorMessage);
                    throw new IllegalArgumentException(errorMessage);
                }
            }
        }
        // If user started the stream first time, offset for all shards will be set to null.
        // So user will use user provided shard iterator type instead of AFTER_SEQUENCE_NUMBER
        // Similarly,
        // If new shard has been added after stream stopped last time,
        // offset for that will be passed as null and based on that IW will use user provided
        // shard iterator.
        //
        for (String shardId : partitionList) {
            if (!partitionOffsetsDTOMap.containsKey(shardId)) {
                PartitionOffsetsDTO partitionOffsetsDTO = new PartitionOffsetsDTO();
                partitionOffsetsDTO.setPartition(shardId);
                partitionOffsetsDTO.setStartOffset(null);
                partitionOffsetsDTOMap.put(shardId, partitionOffsetsDTO);
            }
        }
        kinesisConsumerConfigDTO.setShardSequenceNumbers(
                new ArrayList<>(partitionOffsetsDTOMap
                        .values()));
    }

    public List<String> getTopicPartitionList(StreamSourceConfig sourceConfig) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) sourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        try {
            AmazonKinesis kinesisClient = getKinesisClient(kinesisConnectionConfig);

            ListShardsRequest request = new ListShardsRequest();
            request.setStreamName(kinesisConsumerConfig.getStreamName());

            ListShardsResult result = kinesisClient.listShards(request);

            return result.getShards().stream().map(shard -> shard.getShardId()).collect(Collectors.toList());

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not find kinesis stream", ex);
            String errorMessage = MessageFormat.format("Could not find kinesis stream - {0} in {1} region. Please " +
                            "check the system and stream settings.",
                    kinesisConsumerConfig.getStreamName(), kinesisConnectionConfig.getRegion());

            throw new InvalidConfigException(errorMessage);

        } catch (AWSAssumeRoleException ex) {
            logger.error("Could not assume role.", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.ASSUME_ROLE_ERROR_MESSAGE,
                    kinesisConnectionConfig.getRoleArn());

            throw new InvalidConfigException(errorMessage);
        }
    }

    private AmazonKinesis getKinesisClient(KinesisConnectionConfigDTO kinesisConnectionConfigDTO) {
        String roleArn = kinesisConnectionConfigDTO.getRoleArn();
        String region = kinesisConnectionConfigDTO.getRegion();

        AWSCredentialsProvider credentialsProvider =
                AWSUtil.assumeRoleAndGetTemporarySessionCredentials(roleArn, externalId, region);

        return AmazonKinesisClientBuilder
                .standard()
                .withCredentials(credentialsProvider)
                .withRegion(region)
                .build();

    }
}
