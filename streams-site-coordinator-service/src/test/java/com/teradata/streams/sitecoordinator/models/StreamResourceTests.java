package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class StreamResourceTests {

    @Test
    public void testStreamResourceTests() {
        StartStreamRequestDTO startDto = new StartStreamRequestDTO();
        startDto.setStreamId("streamId");
        startDto.setSourceSystemType(StartStreamRequestDTO.SystemType.KAFKA);
        startDto.setRecordErrorHandlingConfig(new RecordErrorHandlingConfigDTO());
        startDto.setTransformationRules(new ArrayList<RecordFieldTranslationRuleDTO>());
        startDto.setStreamRecordParsingConfig(new StreamRecordParsingConfigDTO());
        StreamResource sr = new StreamResource(startDto);
        sr.setId("streamId");
        assertEquals(StreamResource.ERROR_STREAM_PREFIX.concat("streamId"), sr.getErrorStreamId());
    }
}
