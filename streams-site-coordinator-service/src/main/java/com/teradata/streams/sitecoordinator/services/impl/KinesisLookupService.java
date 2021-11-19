package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.DescribeStreamResult;
import com.amazonaws.services.kinesis.model.GetRecordsRequest;
import com.amazonaws.services.kinesis.model.GetRecordsResult;
import com.amazonaws.services.kinesis.model.GetShardIteratorRequest;
import com.amazonaws.services.kinesis.model.GetShardIteratorResult;
import com.amazonaws.services.kinesis.model.ListShardsRequest;
import com.amazonaws.services.kinesis.model.ListShardsResult;
import com.amazonaws.services.kinesis.model.ListStreamsResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;
import com.amazonaws.services.kinesis.model.Shard;
import com.amazonaws.services.kinesis.model.ShardIteratorType;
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
import java.util.Date;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;

@Service
public class KinesisLookupService implements EventStreamingSystemService {
    private static final Logger logger = LoggerFactory.getLogger(KinesisLookupService.class);

    @Value("${streams.customer-id:CUSTOMER-ID}")
    private String externalId;

    public void validateConfig(Stream stream) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        describeTopic(stream.getSourceConfig());

        logger.info("Validated Kinesis Config - topic: {}.", kinesisConsumerConfig.getStreamName());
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

    public void updateInitialOffsets(Stream stream, List<String> activePartitions) throws InvalidConfigException {
        logger.info("updateOffsets beginning for Kinesis");
        KinesisStreamSourceConfig kinesisStreamSourceConfig = ((KinesisStreamSourceConfig) stream.getSourceConfig());
        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();
        Map<String, PartitionOffsetsDTO> partitionOffsetsDTOMap = kinesisConsumerConfigDTO.convertShardSequenceNumbersToHashmap();

        // If user started the stream first time, offset for all shards will be set to -1.
        // So user will use user provided shard iterator type instead of AFTER_SEQUENCE_NUMBER
        // Similarly,
        // If new shard has been added after stream stopped last time,
        // offset for that will be passed as -1 and based on that IW will use user provided
        // shard iterator.
        //
        for (String shardId : activePartitions) {
            if (!partitionOffsetsDTOMap.containsKey(shardId)) {
                PartitionOffsetsDTO partitionOffsetsDTO = new PartitionOffsetsDTO();
                partitionOffsetsDTO.setPartition(shardId);
                partitionOffsetsDTO.setStartOffset("-1");
                partitionOffsetsDTOMap.put(shardId, partitionOffsetsDTO);
            }
        }
        kinesisConsumerConfigDTO.setShardSequenceNumbers(
                new ArrayList<>(partitionOffsetsDTOMap
                        .values()));

        kinesisConsumerConfigDTO.getShardSequenceNumbers().stream().forEach(partitionOffsetsDTO ->
                stream.getStreamStatus().updateLastCommittedOffsets(partitionOffsetsDTO.getPartition(),
                partitionOffsetsDTO.getStartOffset()));
    }

    public List<String> getTopicPartitionList(StreamSourceConfig sourceConfig) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) sourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();
        String streamName = kinesisConsumerConfig.getStreamName();

        LinkedList<String> filteredPartitions = new LinkedList<>();

        try {
            AmazonKinesis kinesisClient = getKinesisClient(kinesisConnectionConfig);

            ListShardsRequest request = new ListShardsRequest();
            request.setStreamName(streamName);

            ListShardsResult result = kinesisClient.listShards(request);

            result.getShards().forEach(shard -> {
                if(isAnOpenShard(shard)) {
                    filteredPartitions.addFirst(shard.getShardId());
                } else {
                    if(isDataAvailableForConsumingInClosedShard(shard.getShardId(), kinesisConsumerConfig, kinesisClient)){
                        filteredPartitions.addLast(shard.getShardId());
                    }
                }
            });

            logger.debug("Filtered CLOSED and OPEN shards from the list of shards obtained from Kinesis stream - {}",
                    streamName);
            return  filteredPartitions;

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not find kinesis stream", ex);
            
            String errorMessage = MessageFormat.format("Kinesis stream {0} was not found in {1} region. Please " +
                            "check the name and try again",
                    streamName, kinesisConnectionConfig.getRegion());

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

    private void describeTopic(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) streamSourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();
        String streamName = kinesisConsumerConfig.getStreamName();

        try {
            AmazonKinesis kinesisClient = getKinesisClient(kinesisConnectionConfig);

            DescribeStreamResult result = kinesisClient.describeStream(streamName);

            final String VALID_KINESIS_STREAM_STATUS = "ACTIVE";
            String kinesisStreamStatus = result.getStreamDescription().getStreamStatus();
            if (!kinesisStreamStatus.equals(VALID_KINESIS_STREAM_STATUS)) {
                String errorMessage = MessageFormat.format("Kinesis stream - {0} in {1} region is {2} and is not " +
                                "ACTIVE. Please try again after some time.",
                        streamName, kinesisConnectionConfig.getRegion(), kinesisStreamStatus);
                logger.error("Stream - {} is not ACTIVE", streamName);

                throw new InvalidConfigException(errorMessage);
            }

            logger.debug("Got Describe stream result - {}", result);

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not describe kinesis stream", ex);
            String errorMessage = MessageFormat.format("Could not describe kinesis stream - {0} in {1} region. Please" +
                            " check the system and stream settings.",
                    streamName, kinesisConnectionConfig.getRegion());

            throw new InvalidConfigException(errorMessage);

        } catch (AWSAssumeRoleException ex) {
            logger.error("Could not assume role.", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.ASSUME_ROLE_ERROR_MESSAGE,
                    kinesisConnectionConfig.getRoleArn());

            throw new InvalidConfigException(errorMessage);
        }
    }

    private boolean isDataAvailableForConsumingInClosedShard(String closedShard, KinesisConsumerConfigDTO kinesisConsumerConfig,
                                                             AmazonKinesis kinesisClient) {
        logger.debug("Checking if data is available in the closed shard.");
        PartitionOffsetsDTO lastCommittedClosedShardPartitionOffset =
                kinesisConsumerConfig.convertShardSequenceNumbersToHashmap().get(closedShard);

        GetShardIteratorRequest request;
        if (lastCommittedClosedShardPartitionOffset != null &&
                !"-1".equals(lastCommittedClosedShardPartitionOffset.getStartOffset())) {

            logger.debug("Found offsets committed in the management plane for the closed shard - {} of the " +
                    "stream: {}. Trying to read records after the sequence number: {}", closedShard,
                    kinesisConsumerConfig.getStreamName(), lastCommittedClosedShardPartitionOffset.getStartOffset());

            request = new GetShardIteratorRequest()
                    .withStreamName(kinesisConsumerConfig.getStreamName())
                    .withShardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                    .withStartingSequenceNumber(lastCommittedClosedShardPartitionOffset.getStartOffset())
                    .withShardId(closedShard);
        } else {
            logger.debug("There is no offset committed in the management plane for the closed shard - {} of the " +
                    "stream: {}. Trying to read records from the closed shard using the user specified shard iterator" +
                    " type.", closedShard, kinesisConsumerConfig.getStreamName());

            ShardIteratorType type;
            KinesisConsumerConfigDTO.ShardIteratorType userProvidedType =
                    kinesisConsumerConfig.getShardIteratorType();
            switch (userProvidedType) {
                case LATEST:
                    type = ShardIteratorType.LATEST;
                    break;
                case AT_TIMESTAMP:
                    type = ShardIteratorType.AT_TIMESTAMP;
                    break;
                default:
                    type = ShardIteratorType.TRIM_HORIZON;
            }
            request = new GetShardIteratorRequest().withStreamName(kinesisConsumerConfig.getStreamName())
                    .withShardIteratorType(type)
                    .withShardId(closedShard);
            if(type == ShardIteratorType.AT_TIMESTAMP){
                request.setTimestamp(Date.from(kinesisConsumerConfig.getSequenceTimestamp()));
            }
        }

        GetShardIteratorResult getShardIteratorResult = kinesisClient.getShardIterator(request);
        String shardIterator = getShardIteratorResult.getShardIterator();

        GetRecordsRequest getRecordsRequest = new GetRecordsRequest().withShardIterator(shardIterator);
        GetRecordsResult record = kinesisClient.getRecords(getRecordsRequest);

        if(record.getNextShardIterator() == null) {
            logger.debug("There is no more data available for consuming in the closed shard - {} for the stream {}",
                    closedShard, kinesisConsumerConfig.getStreamName());

            return false;
        }

        logger.debug("Data is available for consuming in the closed shard - {} for the stream {}",
                closedShard, kinesisConsumerConfig.getStreamName());
        return true;
    }

    private boolean isAnOpenShard(Shard shard) {
        return shard.getSequenceNumberRange().getEndingSequenceNumber() == null;
    }
}
