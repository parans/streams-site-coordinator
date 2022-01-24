package com.teradata.streams.sitecoordinator.services.impl;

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
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.kinesis.KinesisClient;
import software.amazon.awssdk.services.kinesis.KinesisClientBuilder;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamRequest;
import software.amazon.awssdk.services.kinesis.model.DescribeStreamResponse;
import software.amazon.awssdk.services.kinesis.model.GetRecordsRequest;
import software.amazon.awssdk.services.kinesis.model.GetRecordsResponse;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorRequest;
import software.amazon.awssdk.services.kinesis.model.GetShardIteratorResponse;
import software.amazon.awssdk.services.kinesis.model.ListShardsRequest;
import software.amazon.awssdk.services.kinesis.model.ListShardsResponse;
import software.amazon.awssdk.services.kinesis.model.ListStreamsResponse;
import software.amazon.awssdk.services.kinesis.model.ResourceNotFoundException;
import software.amazon.awssdk.services.kinesis.model.SequenceNumberRange;
import software.amazon.awssdk.services.kinesis.model.Shard;
import software.amazon.awssdk.services.kinesis.model.StreamDescription;
import software.amazon.awssdk.services.kinesis.model.StreamStatus;

import java.io.IOException;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KinesisLookupServiceTest {

    @Spy
    private KinesisLookupService kinesisLookupService;

    @Captor
    private ArgumentCaptor<GetShardIteratorRequest> getShardIteratorRequestArgumentCaptor;

    private static MockedStatic<AWSUtil> mockUtil;
    private static MockedStatic<KinesisClient> mockKinesisClient;

    @BeforeAll
    public static void setup() {
        // static mocks
        mockUtil = Mockito.mockStatic(AWSUtil.class);
        mockKinesisClient = Mockito.mockStatic(KinesisClient.class);
    }

    @AfterAll
    public static void teardown() {
        //  To create a new mock, the existing static mock registration must be deregistered.
        mockUtil.close();
        mockKinesisClient.close();
    }


    @Test
    void testValidateConfig_describeStreamSuccessful_shouldThrowNoException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient kinesisClient = getMockedAmazonKinesisClient(awsCredentialsProvider);

        DescribeStreamResponse mockDescribeStreamResult = mock(DescribeStreamResponse.class);
        StreamDescription mockStreamDescription = mock(StreamDescription.class);
        when(mockDescribeStreamResult.streamDescription()).thenReturn(mockStreamDescription);
        when(kinesisClient.describeStream(any(DescribeStreamRequest.class))).thenReturn(mockDescribeStreamResult);
        when(mockDescribeStreamResult.streamDescription().streamStatus()).thenReturn(StreamStatus.ACTIVE);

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        DescribeStreamResponse mockDescribeStreamResult = mock(DescribeStreamResponse.class);
        StreamDescription mockStreamDescription = mock(StreamDescription.class);
        when(mockDescribeStreamResult.streamDescription()).thenReturn(mockStreamDescription);
        when(amazonKinesis.describeStream(any(DescribeStreamRequest.class))).thenReturn(mockDescribeStreamResult);
        when(mockDescribeStreamResult.streamDescription().streamStatus()).thenReturn(StreamStatus.CREATING);

        Exception ex = assertThrows(InvalidConfigException.class,() -> kinesisLookupService.validateConfig(stream));
        assertEquals(MessageFormat.format(ErrorMessageTemplates.KINESIS_STREAM_NOT_ACTIVE_ERROR_MESSAGE,
                kinesisConsumerConfigDTO.getStreamName(), kinesisConnectionConfig.getRegion(),
                mockDescribeStreamResult.streamDescription().streamStatus()), ex.getMessage());
    }

    @Test
    void testValidateConfig_describeStreamGetKinesisClientThrowsAWSAssumeRoleException_shouldThrowInvalidConfigException()
            throws IOException {
        ReflectionTestUtils.setField(kinesisLookupService, "externalId", "dummyCustomerId");

        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        when(amazonKinesis.describeStream(any(DescribeStreamRequest.class))).thenThrow(ResourceNotFoundException.class);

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListStreamsResponse mockListStreamResult = mock(ListStreamsResponse.class);
        when(amazonKinesis.listStreams()).thenReturn(mockListStreamResult);
        when(mockListStreamResult.streamNames()).thenReturn(getDummyStreams());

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
        when(listShardsResult.shards()).thenReturn(shardList);

        GetShardIteratorResponse mockGetShardIteratorResult = mock(GetShardIteratorResponse.class);
        when(amazonKinesis.getShardIterator(any(GetShardIteratorRequest.class))).thenReturn(mockGetShardIteratorResult);

        GetRecordsResponse mockGetRecordsResult = mock(GetRecordsResponse.class);
        when(amazonKinesis.getRecords(any(GetRecordsRequest.class))).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.nextShardIterator()).thenReturn(null);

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
        when(listShardsResult.shards()).thenReturn(shardList);

        GetShardIteratorResponse mockGetShardIteratorResult = mock(GetShardIteratorResponse.class);
        when(amazonKinesis.getShardIterator(any(GetShardIteratorRequest.class))).thenReturn(mockGetShardIteratorResult);

        GetRecordsResponse mockGetRecordsResult = mock(GetRecordsResponse.class);
        when(amazonKinesis.getRecords(any(GetRecordsRequest.class))).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.nextShardIterator()).thenReturn(null).thenReturn("2346");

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
        when(listShardsResult.shards()).thenReturn(shardList);

        GetShardIteratorResponse mockGetShardIteratorResult = mock(GetShardIteratorResponse.class);
        when(amazonKinesis.getShardIterator(any(GetShardIteratorRequest.class))).thenReturn(mockGetShardIteratorResult);

        GetRecordsResponse mockGetRecordsResult = mock(GetRecordsResponse.class);
        when(amazonKinesis.getRecords(any(GetRecordsRequest.class))).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.nextShardIterator()).thenReturn("2346");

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
        when(listShardsResult.shards()).thenReturn(shardList);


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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
        when(listShardsResult.shards()).thenReturn(shardList);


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

            AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
            KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

            ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
            when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);
            when(listShardsResult.shards()).thenReturn(shardList);

            GetShardIteratorResponse mockGetShardIteratorResult = mock(GetShardIteratorResponse.class);
            when(amazonKinesis.getShardIterator(any(GetShardIteratorRequest.class))).thenReturn(mockGetShardIteratorResult);

            GetRecordsResponse mockGetRecordsResult = mock(GetRecordsResponse.class);
            when(amazonKinesis.getRecords(any(GetRecordsRequest.class))).thenReturn(mockGetRecordsResult);

            when(mockGetRecordsResult.nextShardIterator()).thenReturn("2356");

            // execute
            List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

            // verify
            assertEquals(1, topicPartitionList.size());
            List<String> expectedActivePartitions = new ArrayList<>();
            expectedActivePartitions.add("1");
            assertTrue(topicPartitionList.containsAll(expectedActivePartitions));

            verify(amazonKinesis, atLeastOnce()).getShardIterator(getShardIteratorRequestArgumentCaptor.capture());
            assertEquals(shardIteratorType.name(),
                    getShardIteratorRequestArgumentCaptor.getValue().shardIteratorTypeAsString());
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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);

        ListShardsResponse listShardsResult = mock(ListShardsResponse.class);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenReturn(listShardsResult);

        when(listShardsResult.shards()).thenReturn(shardList);

        GetShardIteratorResponse mockGetShardIteratorResult = mock(GetShardIteratorResponse.class);
        when(amazonKinesis.getShardIterator(any(GetShardIteratorRequest.class))).thenReturn(mockGetShardIteratorResult);

        GetRecordsResponse mockGetRecordsResult = mock(GetRecordsResponse.class);
        when(amazonKinesis.getRecords(any(GetRecordsRequest.class))).thenReturn(mockGetRecordsResult);

        when(mockGetRecordsResult.nextShardIterator()).thenReturn("2356");

        // execute
        List<String> topicPartitionList = kinesisLookupService.getTopicPartitionList(stream.getSourceConfig());

        // verify
        assertEquals(1, topicPartitionList.size());
        List<String> expectedActivePartitions = new ArrayList<>();
        expectedActivePartitions.add("1");
        assertTrue(topicPartitionList.containsAll(expectedActivePartitions));

        verify(amazonKinesis, atLeastOnce()).getShardIterator(getShardIteratorRequestArgumentCaptor.capture());
        assertEquals("AFTER_SEQUENCE_NUMBER", getShardIteratorRequestArgumentCaptor.getValue().shardIteratorTypeAsString());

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

        AwsCredentialsProvider awsCredentialsProvider = mock(AwsCredentialsProvider.class);
        KinesisClient amazonKinesis = getMockedAmazonKinesisClient(awsCredentialsProvider);
        when(amazonKinesis.listShards(any(ListShardsRequest.class))).thenThrow(ResourceNotFoundException.class);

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

    private static KinesisClient getMockedAmazonKinesisClient(AwsCredentialsProvider awsCredentialsProvider) {
        KinesisClient kinesisClient = mock(KinesisClient.class);
        KinesisClientBuilder kinesisClientBuilder = mock(KinesisClientBuilder.class);

        mockUtil.when(() -> AWSUtil.assumeRoleAndGetTemporarySessionCredentials(anyString(), anyString(), anyString()))
                .thenReturn(awsCredentialsProvider);

        mockKinesisClient.when(() -> KinesisClient.builder()).thenReturn(kinesisClientBuilder);

        when(kinesisClientBuilder.credentialsProvider(any())).thenReturn(kinesisClientBuilder);
        when(kinesisClientBuilder.region(any())).thenReturn(kinesisClientBuilder);

        when(kinesisClientBuilder.build()).thenReturn(kinesisClient);

        return kinesisClient;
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
            SequenceNumberRange sequenceNumberRange1 = SequenceNumberRange.builder()
                    .endingSequenceNumber(null)
                    .build();
            Shard shard = Shard.builder()
                    .shardId(String.valueOf(initialShardId))
                    .sequenceNumberRange(sequenceNumberRange1)
                    .build();
            openShards.add(shard);
            initialShardId++;
        }

        return openShards;
    }

    private List<Shard> getClosedShards(int initialShardId, int count) {
        List<Shard> closedShards = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            String randomSequenceNumber = RandomStringUtils.randomNumeric(10).toUpperCase();
            SequenceNumberRange sequenceNumberRange3 = SequenceNumberRange.builder()
                    .endingSequenceNumber(randomSequenceNumber)
                    .build();
            Shard shard = Shard.builder()
                    .shardId(String.valueOf(initialShardId))
                    .sequenceNumberRange(sequenceNumberRange3)
                    .build();
            closedShards.add(shard);
            initialShardId++;
        }

        return closedShards;
    }
}
