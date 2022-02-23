package com.teradata.streams.sitecoordinator.services.impl;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamRequest;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamResponse;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.kinesis.model.GetRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.GetRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorResponse;
import software.amazon.awssdk.services.kinesis.model.ListShardsRequest;
import software.amazon.awssdk.services.kinesis.model.ListShardsResponse;
import software.amazon.awssdk.services.kinesis.model.ListStreamsResponse;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.ShardIteratorType;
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
import software.amazon.awssdk.services.kinesis.model.StreamStatus;

import java.text.MessageFormat;
import java.util.ArrayList;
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
            KinesisClient  kinesisClient = getKinesisClient(kinesisConnectionConfig);
            ListStreamsResponse listStreamsResult = kinesisClient.listStreams();
            return listStreamsResult.streamNames();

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
            KinesisClient kinesisClient = getKinesisClient(kinesisConnectionConfig);

            ListShardsRequest request = ListShardsRequest.builder()
                    .streamName(streamName)
                    .build();

            ListShardsResponse result = kinesisClient.listShards(request);

            result.shards().forEach(shard -> {
                if(isAnOpenShard(shard)) {
                    filteredPartitions.addFirst(shard.shardId());
                } else {
                    if(isDataAvailableForConsumingInClosedShard(shard.shardId(), kinesisConsumerConfig, kinesisClient)){
                        filteredPartitions.addLast(shard.shardId());
                    }
                }
            });

            logger.debug("Filtered CLOSED and OPEN shards from the list of shards obtained from Kinesis stream - {}",
                    streamName);
            return  filteredPartitions;

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not find kinesis stream", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_FOUND_ERROR_MESSAGE,
                    streamName, kinesisConnectionConfig.getRegion());

            throw new InvalidConfigException(errorMessage);

        } catch (AWSAssumeRoleException ex) {
            logger.error("Could not assume role.", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.ASSUME_ROLE_ERROR_MESSAGE,
                    kinesisConnectionConfig.getRoleArn());

            throw new InvalidConfigException(errorMessage);
        }
    }

    protected KinesisClient getKinesisClient(KinesisConnectionConfigDTO kinesisConnectionConfigDTO) {
        String roleArn = kinesisConnectionConfigDTO.getRoleArn();
        String region = kinesisConnectionConfigDTO.getRegion();

        AwsCredentialsProvider  credentialsProvider =
                AWSUtil.assumeRoleAndGetTemporarySessionCredentials(roleArn, externalId, region);

        return KinesisClient.builder()
                .credentialsProvider(credentialsProvider)
                .region(Region.of(region))
                .build();

    }

    private void describeTopic(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) streamSourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();
        String streamName = kinesisConsumerConfig.getStreamName();

        try {
            KinesisClient kinesisClient = getKinesisClient(kinesisConnectionConfig);

            DescribeStreamRequest describeStreamRequest = DescribeStreamRequest.builder()
                                                            .streamName(streamName)
                                                            .build();
            DescribeStreamResponse result =  kinesisClient.describeStream(describeStreamRequest);

            StreamStatus kinesisStreamStatus = result.streamDescription().streamStatus();
            if (kinesisStreamStatus != StreamStatus.ACTIVE) {
                logger.error("Stream - {} is not ACTIVE", streamName);

                String errorMessage = MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_ACTIVE_ERROR_MESSAGE,
                        streamName, kinesisConnectionConfig.getRegion(), kinesisStreamStatus);

                throw new InvalidConfigException(errorMessage);
            }

            logger.debug("Got Describe stream result - {}", result);

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not describe kinesis stream", ex);

            String errorMessage = MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_FOUND_ERROR_MESSAGE,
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
                                                             KinesisClient kinesisClient) {
        logger.debug("Checking if data is available in the closed shard.");
        PartitionOffsetsDTO lastCommittedClosedShardPartitionOffset =
                kinesisConsumerConfig.convertShardSequenceNumbersToHashmap().get(closedShard);

        GetShardIteratorRequest request;
        if (lastCommittedClosedShardPartitionOffset != null &&
                !"-1".equals(lastCommittedClosedShardPartitionOffset.getStartOffset())) {

            logger.debug("Found offsets committed in the management plane for the closed shard - {} of the " +
                    "stream: {}. Trying to read records after the sequence number: {}", closedShard,
                    kinesisConsumerConfig.getStreamName(), lastCommittedClosedShardPartitionOffset.getStartOffset());

            request = GetShardIteratorRequest.builder()
                        .streamName(kinesisConsumerConfig.getStreamName())
                        .shardIteratorType(ShardIteratorType.AFTER_SEQUENCE_NUMBER)
                        .startingSequenceNumber(lastCommittedClosedShardPartitionOffset.getStartOffset())
                        .shardId(closedShard)
                        .build();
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
            GetShardIteratorRequest.Builder requestBuilder = GetShardIteratorRequest.builder()
                                                                .streamName(kinesisConsumerConfig.getStreamName())
                                                                .shardIteratorType(type)
                                                                .shardId(closedShard);
            if(type == ShardIteratorType.AT_TIMESTAMP){
                requestBuilder.timestamp(kinesisConsumerConfig.getSequenceTimestamp());
            }

            request = requestBuilder.build();
        }

        GetShardIteratorResponse getShardIteratorResult = kinesisClient.getShardIterator(request);
        String shardIterator = getShardIteratorResult.shardIterator();

        GetRecordsRequest getRecordsRequest = GetRecordsRequest.builder().shardIterator(shardIterator).build();
        GetRecordsResponse record = kinesisClient.getRecords(getRecordsRequest);

        if(record.nextShardIterator() == null) {
            logger.debug("There is no more data available for consuming in the closed shard - {} for the stream {}",
                    closedShard, kinesisConsumerConfig.getStreamName());

            return false;
        }

        logger.debug("Data is available for consuming in the closed shard - {} for the stream {}",
                closedShard, kinesisConsumerConfig.getStreamName());
        return true;
    }

    private boolean isAnOpenShard(Shard shard) {
        return shard.sequenceNumberRange().endingSequenceNumber() == null;
    }
}
