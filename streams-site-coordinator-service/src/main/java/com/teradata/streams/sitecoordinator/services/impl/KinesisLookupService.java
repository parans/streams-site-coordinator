package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;

import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;

import com.amazonaws.services.kinesis.model.DescribeStreamSummaryRequest;
import com.amazonaws.services.kinesis.model.DescribeStreamSummaryResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.models.KinesisStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.text.MessageFormat;
import java.util.List;

@Service("KINESIS" + ServiceConstants.SYSTEM_LOOKUP_SERVICE_BEAN_NAME_SUFFIX)
@Slf4j
public class KinesisLookupService implements EventStreamingSystemService {
    private static final Logger logger = LoggerFactory.getLogger(KinesisLookupService.class);


    public void validateConfig(Stream stream) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        int partitionCount = getTopicPartitionCount(kinesisStreamSourceConfig);
        logger.info("Validated Kinesis Config - topic: {}, partitionCount: {}",kinesisConsumerConfig.getStreamName(),
                partitionCount);

    }

    public List<String> getTopics(StreamSourceConfig streamSourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public void updateOffsets(StreamSourceConfig sourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public int getTopicPartitionCount(StreamSourceConfig sourceConfig) throws InvalidConfigException {
        KinesisStreamSourceConfig kinesisStreamSourceConfig = (KinesisStreamSourceConfig) sourceConfig;
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfig = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        try {
            AmazonKinesis kinesisClient = getKinesisClient(kinesisConnectionConfig);

            DescribeStreamSummaryRequest describeStreamSummaryRequest =
                    new DescribeStreamSummaryRequest()
                            .withStreamName(kinesisConsumerConfig.getStreamName());

            DescribeStreamSummaryResult describeStreamSummaryResult =
                    kinesisClient.describeStreamSummary(describeStreamSummaryRequest);

            return describeStreamSummaryResult.getStreamDescriptionSummary().getOpenShardCount();

        } catch (ResourceNotFoundException ex) {
            logger.error("Could not find kinesis stream", ex);
            String errorMessage = MessageFormat.format("Could not find kinesis stream - {0} in {1} region. Please " +
                    "check the system and stream settings.",
                    kinesisConsumerConfig.getStreamName(), kinesisConnectionConfig.getRegion());

            throw new InvalidConfigException(errorMessage);

        } catch (AWSAssumeRoleException ex) {
            logger.error("Could not assume role.", ex);

            String errorMessage = MessageFormat.format("Role ARN - {0} or external ID - {1} may be invalid or the " +
                            "role may not have required permissions.",
                    kinesisConnectionConfig.getRoleArn(), kinesisConnectionConfig.getExternalId());

            throw new InvalidConfigException(errorMessage);
        }
    }

    private AmazonKinesis getKinesisClient(KinesisConnectionConfigDTO kinesisConnectionConfigDTO) throws
            AWSAssumeRoleException {
        String roleArn = kinesisConnectionConfigDTO.getRoleArn();
        String externalId = kinesisConnectionConfigDTO.getExternalId();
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
