package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.DescribeStreamSummaryResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;
import com.amazonaws.services.kinesis.model.StreamDescriptionSummary;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.models.KinesisStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.text.MessageFormat;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KinesisLookupServiceTest {

    @Spy
    private KinesisLookupService kinesisLookupService;

    private static MockedStatic<AWSUtil> mockUtil;

    private static MockedStatic<AmazonKinesisClientBuilder> mockAmazonKinesisClientBuilder;

    @BeforeAll
    public static void setup() {
        // static mocks
        mockUtil = Mockito.mockStatic(AWSUtil.class);
        mockAmazonKinesisClientBuilder =
                Mockito.mockStatic(AmazonKinesisClientBuilder.class);
    }

    @AfterAll
    public static void teardown() {
        //  To create a new mock, the existing static mock registration must be deregistered.
        mockUtil.close();
        mockAmazonKinesisClientBuilder.close();
    }


    @Test
    void testValidateConfig_getPartitionCountSuccessful_shouldThrowNoException()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doReturn(2).when(kinesisLookupService).getTopicPartitionCount(any());

        assertDoesNotThrow(() -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testValidateConfig_getPartitionCountThrowsInvalidConfigException_shouldThrowInvalidConfigException()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doThrow(InvalidConfigException.class).when(kinesisLookupService).getTopicPartitionCount(any());

        assertThrows(InvalidConfigException.class, () -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testGetTopics() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.getTopics(stream.getSourceConfig()));
    }

    @Test
    void testGetTopicPartitionCount_validKinesisStreamDetails_returnsPartitionCount() throws IOException,
            InvalidConfigException {
        //setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        DescribeStreamSummaryResult mockDescribeStreamSummaryResult = mock(DescribeStreamSummaryResult.class);
        when(amazonKinesis.describeStreamSummary(any())).thenReturn(mockDescribeStreamSummaryResult);

        StreamDescriptionSummary streamDescriptionSummary = mock(StreamDescriptionSummary.class);
        when(mockDescribeStreamSummaryResult.getStreamDescriptionSummary()).thenReturn(streamDescriptionSummary);
        when(streamDescriptionSummary.getOpenShardCount()).thenReturn(2);

        // execute
        int partitionCount = kinesisLookupService.getTopicPartitionCount(stream.getSourceConfig());

        // verify
        assertEquals(2, partitionCount);

    }

    @Test
    void testGetTopicPartitionCount_getKinesisClientThrowsAWSAssumeRoleException_throwsInvalidConfigException()
            throws IOException {
        //setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();

        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenThrow(AWSAssumeRoleException.class);

        // execute and verify
        Exception ex = assertThrows(InvalidConfigException.class, () ->
                kinesisLookupService.getTopicPartitionCount(stream.getSourceConfig()));

        String
                expectedErrorMessage =
                MessageFormat.format("Role ARN - {0} or external ID - {1} may be invalid or the " +
                                "role may not have required permissions.", kinesisConnectionConfig.getRoleArn(),
                        kinesisConnectionConfig.getExternalId());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testGetTopicPartitionCount_describeStreamSummaryThrowsResourceNotFoundException_throwsInvalidConfigException()
            throws IOException {
        //setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();

        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);
        when(amazonKinesis.describeStreamSummary(any())).thenThrow(ResourceNotFoundException.class);

        // execute
        Exception ex = assertThrows(InvalidConfigException.class, () ->
                kinesisLookupService.getTopicPartitionCount(stream.getSourceConfig()));

        String expectedErrorMessage = MessageFormat.format("Could not find kinesis stream - {0} in {1} region." +
                " Please check the system and stream settings.",
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testUpdateOffsets() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        assertThrows(UnsupportedOperationException.class,
                () -> kinesisLookupService.updateOffsets(stream.getSourceConfig()));
    }

    private static AmazonKinesis getMockedAmazonKinesisClient(AWSCredentialsProvider awsCredentialsProvider) {
        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenReturn(awsCredentialsProvider);

        AmazonKinesisClientBuilder amazonKinesisClientBuilder = mock(AmazonKinesisClientBuilder.class);
        AmazonKinesis amazonKinesis = mock(AmazonKinesis.class);

        mockAmazonKinesisClientBuilder.when(AmazonKinesisClientBuilder::standard)
                .thenReturn(amazonKinesisClientBuilder);

        when(amazonKinesisClientBuilder.withCredentials(awsCredentialsProvider)).thenReturn(amazonKinesisClientBuilder);
        when(amazonKinesisClientBuilder.withRegion(anyString())).thenReturn(amazonKinesisClientBuilder);

        when(amazonKinesisClientBuilder.build()).thenReturn(amazonKinesis);
        return amazonKinesis;
    }
}
