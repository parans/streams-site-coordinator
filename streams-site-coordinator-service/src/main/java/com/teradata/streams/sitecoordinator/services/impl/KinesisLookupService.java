package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;

import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

@Service("KINESIS" + ServiceConstants.SYSTEM_LOOKUP_SERVICE_BEAN_NAME_SUFFIX)
@Slf4j
public class KinesisLookupService implements EventStreamingSystemService {

    public void validateConfig(Stream stream) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");
    }

    public List<String> getTopics(StreamSourceConfig streamSourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public void updateOffsets(StreamSourceConfig sourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public int getTopicPartitionCount(StreamSourceConfig sourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");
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
