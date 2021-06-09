package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class IngestWorkerConsumeActionTest {

    private StreamResource stream;
    private StartStreamRequestDTO startStreamRequestDTO;
    private StreamAllocationPlan streamAllocationPlan;

    private final String streamId = "stream12345";
    private final String workerId = "worker";

    @BeforeEach
    void setup() {
        startStreamRequestDTO = new StartStreamRequestDTO();
        startStreamRequestDTO.setStreamId(streamId);
        startStreamRequestDTO.setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
        KafkaConsumerConfigDTO consumerDto = new KafkaConsumerConfigDTO();
        consumerDto.setPartitionOffsets(List.of(new PartitionOffsetsDTO()));
        startStreamRequestDTO.setKafkaConsumerConfig(consumerDto);
        
        StreamAllocationStrategy strategy = new DefaultStreamAllocationStrategy(1);
        strategy.setWorkerIds(List.of(workerId));
        streamAllocationPlan = new StreamAllocationPlan(streamId, 1, 1, strategy);
    }

    @Test
    void testIngestWorkerConsumeActionWithoutErrorShredding() {
        startStreamRequestDTO.setRecordErrorHandlingConfig(null);
        stream = new StreamResource(startStreamRequestDTO);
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
    void testIngestWorkerConsumeActionWithErrorShredding() {
        RecordErrorHandlingConfigDTO dto = new RecordErrorHandlingConfigDTO();
        dto.setErrorTableName("tableName");
        startStreamRequestDTO.setRecordErrorHandlingConfig(dto);

        stream = new StreamResource(startStreamRequestDTO);
        stream.setStreamAllocationPlan(streamAllocationPlan);

        IngestWorkerConsumeAction action = IngestWorkerConsumeAction.from(stream, workerId);
        assertTrue(action.getEnableErrorRecords());
    }
}