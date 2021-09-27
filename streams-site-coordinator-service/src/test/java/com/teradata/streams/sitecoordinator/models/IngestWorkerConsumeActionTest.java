package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IngestWorkerConsumeActionTest {

    private final String streamId = "stream12345";
    private final String workerId = "worker";

    private StreamAllocationPlan streamAllocationPlan;


    @BeforeEach
    void setup() {
        List<String> partitionList = new ArrayList<>();
        partitionList.add(Integer.toString(0));
        StreamAllocationStrategy strategy = new DefaultStreamAllocationStrategy(partitionList);
        strategy.setWorkerIds(List.of(workerId));
        streamAllocationPlan = new StreamAllocationPlan(streamId, 1, 1, strategy);
    }

    @Test
    void testIngestWorkerConsumeAction_kafka_WithoutErrorShredding() {
        StartStreamRequestDTO startStreamRequestDTO = new StartStreamRequestDTO();
        startStreamRequestDTO.setStreamId(streamId);

        startStreamRequestDTO.setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
        KafkaConsumerConfigDTO consumerDto = new KafkaConsumerConfigDTO();
        consumerDto.setPartitionOffsets(List.of(new PartitionOffsetsDTO()));
        startStreamRequestDTO.setKafkaConsumerConfig(consumerDto);

        startStreamRequestDTO.setRecordErrorHandlingConfig(null);
        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);
        
        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);
        assertEquals(streamId, action.getStreamId());
        assertEquals(workerId, action.getWorkerId());
        assertEquals("consume", action.getAction());
        assertFalse(action.getEnableErrorRecords());
        
        RecordErrorHandlingConfigDTO dto = new RecordErrorHandlingConfigDTO();
        dto.setErrorTableName(null);
        startStreamRequestDTO.setRecordErrorHandlingConfig(dto);
        
        Stream spyStream = Mockito.spy(new StreamResource(startStreamRequestDTO));
        spyStream.setStreamAllocationPlan(streamAllocationPlan);

        ErrorRecordsConfig errorRecordsConfig = new ErrorRecordsConfig(dto);
        Mockito.doReturn(errorRecordsConfig).when(spyStream).getRecordErrorHandlingConfig();

        action = IngestWorkerConsumeAction.from(spyStream, workerId);
        assertFalse(action.getEnableErrorRecords());
    }

    @Test
    void testIngestWorkerConsumeAction_kafka_WithErrorShredding() {
        List<String> partitionList = new ArrayList<>();
        partitionList.add(Integer.toString(0));

        StartStreamRequestDTO startStreamRequestDTO = new StartStreamRequestDTO();
        startStreamRequestDTO.setStreamId(streamId);
        StreamAllocationStrategy strategy = new DefaultStreamAllocationStrategy(partitionList);
        strategy.setWorkerIds(List.of(workerId));

        startStreamRequestDTO.setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
        KafkaConsumerConfigDTO consumerDto = new KafkaConsumerConfigDTO();
        consumerDto.setPartitionOffsets(List.of(new PartitionOffsetsDTO()));
        startStreamRequestDTO.setKafkaConsumerConfig(consumerDto);

        RecordErrorHandlingConfigDTO dto = new RecordErrorHandlingConfigDTO();
        dto.setErrorTableName("tableName");
        startStreamRequestDTO.setRecordErrorHandlingConfig(dto);

        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);

        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);
        assertTrue(action.getEnableErrorRecords());
    }

    @Test
    void testIngestWorkerConsumeAction_KinesisConfigWithRecordErrorHandlingConfig_shouldCopyConfigsFromStreamToIngestWorkerConsumeAction()
            throws IOException {
        // setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);

        // execute
        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);

        // verify
        assertEquals("6356ef02-6273-11eb-ae93-0242ac130002", action.getStreamId());
        assertEquals(workerId, action.getWorkerId());
        assertEquals("consume", action.getAction());

        KinesisConsumerConfigDTO actionConsumerConfig =
                ((KinesisStreamSourceConfig) action.getStreamSourceConfig()).getKinesisConsumerConfigDTO();
        assertEquals("2016-04-04T19:58:46.480Z", actionConsumerConfig.getSequenceTimestamp().toInstant().toString());

        assertTrue(action.getEnableErrorRecords());
    }

    @Test
    void testIngestWorkerConsumeAction_KinesisConfigWithoutRecordErrorHandlingConfig_shouldCopyConfigsFromStreamToIngestWorkerConsumeAction()
            throws IOException {
        // setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();

        startStreamRequestDTO.setRecordErrorHandlingConfig(null);
        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);

        // execute
        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);

        // verify
        assertEquals("6356ef02-6273-11eb-ae93-0242ac130002", action.getStreamId());
        assertEquals(workerId, action.getWorkerId());
        assertEquals("consume", action.getAction());

        KinesisConsumerConfigDTO actionConsumerConfig =
                ((KinesisStreamSourceConfig) action.getStreamSourceConfig()).getKinesisConsumerConfigDTO();
        assertEquals("2016-04-04T19:58:46.480Z", actionConsumerConfig.getSequenceTimestamp().toInstant().toString());

        assertFalse(action.getEnableErrorRecords());
    }

    @Test
    void testIngestWorkerConsumeAction_KinesisConfigWithErrorTableNameNull_shouldCopyConfigsFromStreamToIngestWorkerConsumeAction()
            throws IOException {
        // setup
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();

        startStreamRequestDTO.getRecordErrorHandlingConfig().setErrorTableName(null);
        Stream stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);

        // execute
        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);

        // verify
        assertEquals("6356ef02-6273-11eb-ae93-0242ac130002", action.getStreamId());
        assertEquals(workerId, action.getWorkerId());
        assertEquals("consume", action.getAction());

        KinesisConsumerConfigDTO actionConsumerConfig =
                ((KinesisStreamSourceConfig) action.getStreamSourceConfig()).getKinesisConsumerConfigDTO();
        assertEquals("2016-04-04T19:58:46.480Z", actionConsumerConfig.getSequenceTimestamp().toInstant().toString());

        KinesisConnectionConfigDTO actionConnectionConfig =
                ((KinesisStreamSourceConfig) action.getStreamSourceConfig()).getKinesisConnectionConfigDTO();
        assertEquals("us-west-2", actionConnectionConfig.getRegion());


        assertEquals(StreamRecordParsingConfigDTO.DataFormat.JSON, action.getShreddingConfig().getStreamRecordParsingConfigDTO().getDataFormat());

        assertFalse(action.getEnableErrorRecords());
    }
}
