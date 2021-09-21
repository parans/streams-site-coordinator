package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.DescribeStreamSummaryResult;
import com.amazonaws.services.kinesis.model.ListShardsRequest;
import com.amazonaws.services.kinesis.model.ListShardsResult;
import com.amazonaws.services.kinesis.model.ListStreamsResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;
import com.amazonaws.services.kinesis.model.Shard;
import com.amazonaws.services.kinesis.model.StreamDescriptionSummary;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKinesisConfigException;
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
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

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

        doReturn(MockModels.getInstance().getKinesisPartitions(2)).when(kinesisLookupService).getTopicPartitionList(any());

        assertDoesNotThrow(() -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testValidateConfig_getPartitionCountThrowsInvalidConfigException_shouldThrowInvalidConfigException()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doThrow(InvalidConfigException.class).when(kinesisLookupService).getTopicPartitionList(any());

        assertThrows(InvalidConfigException.class, () -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testGetTopics_validPayload_shouldReturnTopics() throws IOException, InvalidConfigException {
        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListStreamsResult mockListStreamResult = mock(ListStreamsResult.class);
        when(amazonKinesis.listStreams()).thenReturn(mockListStreamResult);
        when(mockListStreamResult.getStreamNames()).thenReturn(getDummyStreams());

        // execute
        List<String> topics = kinesisLookupService.getTopics(stream.getSourceConfig());

        // verify
        assertEquals(getDummyStreams().get(0), topics.get(0));
        assertEquals(getDummyStreams().get(1), topics.get(1));
        assertEquals(getDummyStreams().get(2), topics.get(2));
    }

    @Test
    void testGetTopics_getKinesisClientThrowsAWSAssumeRoleException_throwsInvalidConfigException() throws IOException{
        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();


        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenThrow(AWSAssumeRoleException.class);

        // execute and verify
        Exception ex = assertThrows(InvalidKinesisConfigException.class, () ->
                kinesisLookupService.getTopics(stream.getSourceConfig()));

        String
                expectedErrorMessage =
                MessageFormat.format("There was an error in assuming the role - {0}. " +
                        "Please verify that the role exists and has a trust relationship established with the " +
                        "Teradata account.", kinesisConnectionConfig.getRoleArn());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testGetTopicPartitionCount_validKinesisStreamDetails_returnsPartitionList() throws IOException,
            InvalidConfigException {
        //setup
        List<Shard> shardList = new ArrayList<>();
        Shard shard1 = mock(Shard.class);
        Shard shard2 = mock(Shard.class);
        shardList.add(shard1);
        shardList.add(shard2);
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);

        when(listShardsResult.getShards()).thenReturn(shardList);

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(2, topicPartitionList.size());

    }

    @Test
    void testGetTopicPartitionCount_getKinesisClientThrowsAWSAssumeRoleException_throwsInvalidConfigException()
            throws IOException {
        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();

        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenThrow(AWSAssumeRoleException.class);

        // execute and verify
        Exception ex = assertThrows(InvalidConfigException.class, () ->
                kinesisLookupService.getTopicPartitionList(stream.getSourceConfig()));

        String
                expectedErrorMessage =
                MessageFormat.format("There was an error in assuming the role - {0}. " +
                        "Please verify that the role exists and has a trust relationship established with the " +
                        "Teradata account.", kinesisConnectionConfig.getRoleArn());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testGetTopicPartitionCount_ListShardsThrowsResourceNotFoundException_throwsInvalidConfigException()
            throws IOException {
        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();

        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);
        when(amazonKinesis.listShards(any())).thenThrow(ResourceNotFoundException.class);

        // execute
        Exception ex = assertThrows(InvalidConfigException.class, () ->
                kinesisLookupService.getTopicPartitionList(stream.getSourceConfig()));

        String expectedErrorMessage = MessageFormat.format("Could not find kinesis stream - {0} in {1} region." +
                " Please check the system and stream settings.",
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testUpdateOffsets_lessPartitionsCompareToMP_throwsIllegalArgumentException() throws IOException,
            InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doReturn(MockModels.getInstance().getKinesisPartitions(1)).when(kinesisLookupService).getTopicPartitionList(any());

        assertThrows(IllegalArgumentException.class,
                () -> kinesisLookupService.updateOffsets(stream.getSourceConfig()));
    }


    @Test
    void testUpdateOffsets_withActualPartitions_shouldUpdateObject() throws IOException,
            InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doReturn(MockModels.getInstance().getKinesisPartitions(2)).when(kinesisLookupService).getTopicPartitionList(any());

        // Execute
        kinesisLookupService.updateOffsets(stream.getSourceConfig());

        // Verify
        List<PartitionOffsetsDTO> partitionOffsetsDTOList =
                ((KinesisStreamSourceConfig)stream.getSourceConfig()).getKinesisConsumerConfigDTO().getShardSequenceNumbers();
        assertEquals(2, partitionOffsetsDTOList.size());
    }

    @Test
    void testUpdateOffsets_withNoPartitionsFromMP_shouldUpdateObject() throws IOException,
            InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        startStreamRequestDTO.getKinesisConsumerConfig().setShardSequenceNumbers(null);
        Stream stream = new StreamResource(startStreamRequestDTO);

        doReturn(MockModels.getInstance().getKinesisPartitions(2)).when(kinesisLookupService).getTopicPartitionList(any());

        // Execute
        kinesisLookupService.updateOffsets(stream.getSourceConfig());

        // Verify
        List<PartitionOffsetsDTO> partitionOffsetsDTOList =
                ((KinesisStreamSourceConfig)stream.getSourceConfig()).getKinesisConsumerConfigDTO().getShardSequenceNumbers();
        assertEquals(2, partitionOffsetsDTOList.size());
        assertEquals(null, partitionOffsetsDTOList.get(0).getStartOffset());
    }

    @Test
    void testUpdateOffsets_withLessPartitionsFromMP_shouldUpdateObject() throws IOException,
            InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        doReturn(MockModels.getInstance().getKinesisPartitions(4)).when(kinesisLookupService).getTopicPartitionList(any());

        // Execute
        kinesisLookupService.updateOffsets(stream.getSourceConfig());

        // Verify
        List<PartitionOffsetsDTO> partitionOffsetsDTOList =
                ((KinesisStreamSourceConfig)stream.getSourceConfig()).getKinesisConsumerConfigDTO().getShardSequenceNumbers();
        assertEquals(4, partitionOffsetsDTOList.size());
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

    private List<String> getDummyStreams(){
        LinkedList<String> dummyStreams = new LinkedList<>();
        dummyStreams.add("dummyTopic1");
        dummyStreams.add("dummyTopic2");
        dummyStreams.add("dummyTopic3");
        return dummyStreams;
    }
}
