package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.auth.AWSCredentialsProvider;
import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.AmazonKinesisClientBuilder;
import com.amazonaws.services.kinesis.model.DescribeStreamResult;
import com.amazonaws.services.kinesis.model.GetRecordsResult;
import com.amazonaws.services.kinesis.model.GetShardIteratorRequest;
import com.amazonaws.services.kinesis.model.GetShardIteratorResult;
import com.amazonaws.services.kinesis.model.ListShardsResult;
import com.amazonaws.services.kinesis.model.ListStreamsResult;
import com.amazonaws.services.kinesis.model.ResourceNotFoundException;
import com.amazonaws.services.kinesis.model.SequenceNumberRange;
import com.amazonaws.services.kinesis.model.Shard;
import com.amazonaws.services.kinesis.model.StreamDescription;
import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.AWSAssumeRoleException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKinesisConfigException;
import com.teradata.streams.sitecoordinator.models.KinesisStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.util.AWSUtil;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.apache.commons.lang3.RandomStringUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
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

    @Captor
    private ArgumentCaptor<GetShardIteratorRequest> getShardIteratorRequestArgumentCaptor;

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
    void testValidateConfig_describeStreamSuccessful_shouldThrowNoException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        DescribeStreamResult mockDescribeStreamResult = mock(DescribeStreamResult.class);
        StreamDescription mockStreamDescription = mock(StreamDescription.class);
        when(mockDescribeStreamResult.getStreamDescription()).thenReturn(mockStreamDescription);
        when(amazonKinesis.describeStream(anyString())).thenReturn(mockDescribeStreamResult);
        when(mockDescribeStreamResult.getStreamDescription().getStreamStatus()).thenReturn("ACTIVE");

        assertDoesNotThrow(() -> kinesisLookupService.validateConfig(stream));
    }

    @Test
    void testValidateConfig_streamStatusNotActive_shouldThrowInvalidConfigException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        DescribeStreamResult mockDescribeStreamResult = mock(DescribeStreamResult.class);
        StreamDescription mockStreamDescription = mock(StreamDescription.class);
        when(mockDescribeStreamResult.getStreamDescription()).thenReturn(mockStreamDescription);
        when(amazonKinesis.describeStream(anyString())).thenReturn(mockDescribeStreamResult);
        when(mockDescribeStreamResult.getStreamDescription().getStreamStatus()).thenReturn("CREATING");

        Exception ex = assertThrows(InvalidConfigException.class,() -> kinesisLookupService.validateConfig(stream));
        assertEquals(MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_ACTIVE_ERROR_MESSAGE,
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion(),
                mockDescribeStreamResult.getStreamDescription().getStreamStatus()), ex.getMessage());
    }

    @Test
    void testValidateConfig_describeStreamGetKinesisClientThrowsAWSAssumeRoleException_shouldThrowInvalidConfigException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenThrow(AWSAssumeRoleException.class);

        Exception ex = assertThrows(InvalidConfigException.class,() -> kinesisLookupService.validateConfig(stream));
        assertEquals("There was an error in assuming the role - arn:aws:iam::123456789012:role/KinesisRoleForTD. " +
                "Please verify that the role exists and has a trust relationship established with the Teradata account.",
                ex.getMessage());
    }

    @Test
    void testValidateConfig_describeStreamThrowsResourceNotFoundException_shouldThrowInvalidConfigException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        KinesisStreamSourceConfig kinesisStreamSourceConfig =
                (KinesisStreamSourceConfig) stream.getSourceConfig();
        KinesisConnectionConfigDTO kinesisConnectionConfig = kinesisStreamSourceConfig.getKinesisConnectionConfigDTO();
        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = kinesisStreamSourceConfig.getKinesisConsumerConfigDTO();

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        when(amazonKinesis.describeStream(anyString())).thenThrow(ResourceNotFoundException.class);

        Exception ex = assertThrows(InvalidConfigException.class,() -> kinesisLookupService.validateConfig(stream));
        assertEquals(MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_FOUND_ERROR_MESSAGE,
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion()), ex.getMessage());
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
    void testGetTopicPartitionCount_kinesisStreamContains2OpenShardsAnd1ClosedShardWithoutData_returnsPartitionList() throws IOException,
            InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>();
        shardList.addAll(getOpenShards(1, 2));
        shardList.addAll(getClosedShards(3, 1));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("456");

        PartitionOffsetsDTO partitionOffsetsDTO2 = new PartitionOffsetsDTO();
        partitionOffsetsDTO2.setPartition("2");
        partitionOffsetsDTO2.setStartOffset("789");

        PartitionOffsetsDTO partitionOffsetsDTO3 = new PartitionOffsetsDTO();
        partitionOffsetsDTO3.setPartition("3");
        partitionOffsetsDTO3.setStartOffset("789");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);
        partitionOffsetsDTOS.add(partitionOffsetsDTO2);
        partitionOffsetsDTOS.add(partitionOffsetsDTO3);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);

        GetShardIteratorResult mockGetShardIteratorResult = mock(GetShardIteratorResult.class);
        when(amazonKinesis.getShardIterator(any())).thenReturn(mockGetShardIteratorResult);

        GetRecordsResult mockGetRecordsResult = mock(GetRecordsResult.class);
        when(amazonKinesis.getRecords(any())).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.getNextShardIterator()).thenReturn(null);

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(2, topicPartitionList.size());

    }

    @Test
    void testGetTopicPartitionCount_kinesisStreamContains1ClosedShardWithoutDataAnd1WithData_returnsPartitionList() throws IOException,
            InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>(getClosedShards(1, 2));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("456");

        PartitionOffsetsDTO partitionOffsetsDTO2 = new PartitionOffsetsDTO();
        partitionOffsetsDTO2.setPartition("2");
        partitionOffsetsDTO2.setStartOffset("789");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);
        partitionOffsetsDTOS.add(partitionOffsetsDTO2);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);

        GetShardIteratorResult mockGetShardIteratorResult = mock(GetShardIteratorResult.class);
        when(amazonKinesis.getShardIterator(any())).thenReturn(mockGetShardIteratorResult);

        GetRecordsResult mockGetRecordsResult = mock(GetRecordsResult.class);
        when(amazonKinesis.getRecords(any())).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.getNextShardIterator()).thenReturn(null).thenReturn("2346");

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        assertEquals("2", topicPartitionList.get(0));

    }

    @Test
    void testGetTopicPartitionCount_kinesisStreamContains1ClosedShardWithDataAndOffsetsNotCommittedInMp_returnsPartitionList()
            throws IOException, InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>(getClosedShards(1, 1));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("-1");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);

        GetShardIteratorResult mockGetShardIteratorResult = mock(GetShardIteratorResult.class);
        when(amazonKinesis.getShardIterator(any())).thenReturn(mockGetShardIteratorResult);

        GetRecordsResult mockGetRecordsResult = mock(GetRecordsResult.class);
        when(amazonKinesis.getRecords(any())).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.getNextShardIterator()).thenReturn("2346");

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        assertEquals("1", topicPartitionList.get(0));

    }

    @Test
    void testGetTopicPartitionCount_kinesisStreamContains1OpenShardAndDataNotConsumed_returnsPartitionList()
            throws IOException, InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>(getOpenShards(1, 1));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("-1");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);


        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        assertEquals("1", topicPartitionList.get(0));

    }

    @Test
    void testGetTopicPartitionCount_kinesisStreamContainsANewOpenShardAndIsNotPresentInMpOffsetList_returnsPartitionList()
            throws IOException, InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>(getOpenShards(2, 1));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("234");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);


        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        List<String> expectedActivePartitions = new ArrayList<>();
        expectedActivePartitions.add("2");
        System.out.println("topic list"+topicPartitionList);
        assertTrue(topicPartitionList.containsAll(expectedActivePartitions));

    }

    @Test
    void testGetTopicPartitionCount_dataNotConsumedFromClosedShard_shouldUseUserSpecifiedShardIteratorType()
            throws IOException, InvalidConfigException {

        //setup
        List<KinesisConsumerConfigDTO.ShardIteratorType> shardIteratorTypes = new ArrayList<>();
        shardIteratorTypes.add(KinesisConsumerConfigDTO.ShardIteratorType.LATEST);
        shardIteratorTypes.add(KinesisConsumerConfigDTO.ShardIteratorType.TRIM_HORIZON);
        shardIteratorTypes.add(KinesisConsumerConfigDTO.ShardIteratorType.AT_TIMESTAMP);
        for (KinesisConsumerConfigDTO.ShardIteratorType shardIteratorType: shardIteratorTypes) {


            ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

            List<Shard> shardList = new ArrayList<>(getClosedShards(1, 1));

            StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
            Stream stream = new StreamResource(startStreamRequestDTO);

            KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                    .getKinesisConsumerConfigDTO();
            kinesisConsumerConfigDTO.setShardIteratorType(shardIteratorType);
            List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
            PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
            partitionOffsetsDTO1.setPartition("1");
            partitionOffsetsDTO1.setStartOffset("-1");

            partitionOffsetsDTOS.add(partitionOffsetsDTO1);

            kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

            AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
            AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

            ListShardsResult listShardsResult = mock(ListShardsResult.class);
            when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
            when(listShardsResult.getShards()).thenReturn(shardList);

            GetShardIteratorResult mockGetShardIteratorResult = spy(GetShardIteratorResult.class);
            when(amazonKinesis.getShardIterator(any())).thenReturn(mockGetShardIteratorResult);

            GetRecordsResult mockGetRecordsResult = mock(GetRecordsResult.class);
            when(amazonKinesis.getRecords(any())).thenReturn(mockGetRecordsResult);

            when(mockGetRecordsResult.getNextShardIterator()).thenReturn("2356");

            // execute
            List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

            // verify
            assertEquals(1, topicPartitionList.size());
            List<String> expectedActivePartitions = new ArrayList<>();
            expectedActivePartitions.add("1");
            assertTrue(topicPartitionList.containsAll(expectedActivePartitions));

            verify(amazonKinesis, atLeastOnce()).getShardIterator(getShardIteratorRequestArgumentCaptor.capture());
            assertEquals(shardIteratorType.name(), getShardIteratorRequestArgumentCaptor.getValue().getShardIteratorType());
        }
    }

    @Test
    void testGetTopicPartitionCount_fewDataConsumedFromClosedShardAndShardIteratorTypeIsAT_TIMESTAMP_returnsPartitionList()
            throws IOException, InvalidConfigException {

        //setup
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        List<Shard> shardList = new ArrayList<>(getClosedShards(1, 1));

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("345");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        AWSCredentialsProvider awsCredentialsProvider = mock(AWSCredentialsProvider.class);
        AmazonKinesis amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResult listShardsResult = mock(ListShardsResult.class);
        when(amazonKinesis.listShards(any())).thenReturn(listShardsResult);
        when(listShardsResult.getShards()).thenReturn(shardList);

        GetShardIteratorResult mockGetShardIteratorResult = spy(GetShardIteratorResult.class);
        when(amazonKinesis.getShardIterator(any())).thenReturn(mockGetShardIteratorResult);

        GetRecordsResult mockGetRecordsResult = mock(GetRecordsResult.class);
        when(amazonKinesis.getRecords(any())).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.getNextShardIterator()).thenReturn("2356");

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        List<String> expectedActivePartitions = new ArrayList<>();
        expectedActivePartitions.add("1");
        assertTrue(topicPartitionList.containsAll(expectedActivePartitions));

        verify(amazonKinesis, atLeastOnce()).getShardIterator(getShardIteratorRequestArgumentCaptor.capture());
        assertEquals("AFTER_SEQUENCE_NUMBER", getShardIteratorRequestArgumentCaptor.getValue().getShardIteratorType());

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

        String expectedErrorMessage = MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_FOUND_ERROR_MESSAGE,
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion());

        assertEquals(expectedErrorMessage, ex.getMessage());

    }

    @Test
    void testUpdateOffsets_lessPartitionsInKinesisStreamComparedToMP_shouldUpdatesOffsets()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        List<String> activePartitionsInKinesisStream = new ArrayList<>();
        activePartitionsInKinesisStream.add("1");

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("345");

        PartitionOffsetsDTO partitionOffsetsDTO2 = new PartitionOffsetsDTO();
        partitionOffsetsDTO2.setPartition("2");
        partitionOffsetsDTO2.setStartOffset("789");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);
        partitionOffsetsDTOS.add(partitionOffsetsDTO2);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        // execute
        kinesisLookupService.updateInitialOffsets(stream, activePartitionsInKinesisStream);

        // verify
        assertEquals(2, kinesisConsumerConfigDTO.getShardSequenceNumbers().size());
        assertEquals(2, stream.getStreamStatus().getLastCommitedOffsets().size());

    }

    @Test
    void testUpdateOffsets_newPartitionsInKinesisStreamComparedToMP_shouldUpdatesOffsets()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        List<String> activePartitionsInKinesisStream = new ArrayList<>();
        activePartitionsInKinesisStream.add("5");

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("345");

        PartitionOffsetsDTO partitionOffsetsDTO2 = new PartitionOffsetsDTO();
        partitionOffsetsDTO2.setPartition("2");
        partitionOffsetsDTO2.setStartOffset("789");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);
        partitionOffsetsDTOS.add(partitionOffsetsDTO2);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        // execute
        kinesisLookupService.updateInitialOffsets(stream, activePartitionsInKinesisStream);

        // verify
        assertEquals(3, kinesisConsumerConfigDTO.getShardSequenceNumbers().size());
        assertEquals(3, stream.getStreamStatus().getLastCommitedOffsets().size());

        PartitionOffsetsDTO partitionOffsetsDTO =
                kinesisConsumerConfigDTO.convertShardSequenceNumbersToHashmap().get("5");
        assertEquals("-1", partitionOffsetsDTO.getStartOffset());

    }

    @Test
    void testUpdateOffsets_noPartitionsInMpAnd1PartitionInKinesisStream_shouldUpdatesOffsets()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        List<String> activePartitionsInKinesisStream = new ArrayList<>();
        activePartitionsInKinesisStream.add("1");

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        // execute
        kinesisLookupService.updateInitialOffsets(stream, activePartitionsInKinesisStream);

        // verify
        assertEquals(1, kinesisConsumerConfigDTO.getShardSequenceNumbers().size());
        assertEquals(1, stream.getStreamStatus().getLastCommitedOffsets().size());

        PartitionOffsetsDTO partitionOffsetsDTO =
                kinesisConsumerConfigDTO.convertShardSequenceNumbersToHashmap().get("1");
        assertEquals("-1", partitionOffsetsDTO.getStartOffset());

    }

    @Test
    void testUpdateOffsets_1PartitionInMpAndNoPartitionsInKinesisStream_shouldUpdatesOffsets()
            throws IOException, InvalidConfigException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        List<String> activePartitionsInKinesisStream = new ArrayList<>();

        KinesisConsumerConfigDTO kinesisConsumerConfigDTO = ((KinesisStreamSourceConfig) stream.getSourceConfig())
                .getKinesisConsumerConfigDTO();
        List<PartitionOffsetsDTO> partitionOffsetsDTOS = new ArrayList<>();
        PartitionOffsetsDTO partitionOffsetsDTO1 = new PartitionOffsetsDTO();
        partitionOffsetsDTO1.setPartition("1");
        partitionOffsetsDTO1.setStartOffset("345");

        partitionOffsetsDTOS.add(partitionOffsetsDTO1);

        kinesisConsumerConfigDTO.setShardSequenceNumbers(partitionOffsetsDTOS);

        // execute
        kinesisLookupService.updateInitialOffsets(stream, activePartitionsInKinesisStream);

        // verify
        assertEquals(1, kinesisConsumerConfigDTO.getShardSequenceNumbers().size());
        assertEquals(1, stream.getStreamStatus().getLastCommitedOffsets().size());

        PartitionOffsetsDTO partitionOffsetsDTO =
                kinesisConsumerConfigDTO.convertShardSequenceNumbersToHashmap().get("1");
        assertEquals("345", partitionOffsetsDTO.getStartOffset());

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

    private List<Shard> getOpenShards(int initialShardId, int count) {
        List<Shard> openShards = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Shard shard = spy(Shard.class);
            shard.setShardId(String.valueOf(initialShardId));
            SequenceNumberRange sequenceNumberRange1 = new SequenceNumberRange();
            sequenceNumberRange1.setEndingSequenceNumber(null);
            shard.setSequenceNumberRange(sequenceNumberRange1);
            openShards.add(shard);
            initialShardId++;
        }

        return openShards;
    }

    private List<Shard> getClosedShards(int initialShardId, int count) {
        List<Shard> closedShards = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Shard shard = spy(Shard.class);
            shard.setShardId(String.valueOf(initialShardId));
            SequenceNumberRange sequenceNumberRange3 = new SequenceNumberRange();
            String randomSequenceNumber = RandomStringUtils.randomNumeric(10).toUpperCase();
            sequenceNumberRange3.setEndingSequenceNumber(randomSequenceNumber);
            shard.setSequenceNumberRange(sequenceNumberRange3);
            closedShards.add(shard);
            initialShardId++;
        }

        return closedShards;
    }
}
