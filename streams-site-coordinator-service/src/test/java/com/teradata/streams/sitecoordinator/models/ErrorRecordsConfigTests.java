package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ErrorRecordsConfigTests {

    @Test
    public void testErrorDto() {
        ErrorRecordsConfig erc = new ErrorRecordsConfig();
        assertEquals(8, erc.getTransformationRules().size());
    }

    @Test
    public void testErrorDtoSetter() {
        ErrorRecordsConfig erc = new ErrorRecordsConfig();
        RecordErrorHandlingConfigDTO dto = new RecordErrorHandlingConfigDTO();
        dto.setErrorTableName("LOL_ERROR_TABLE");
        erc.setRecordErrorHandlingConfigDTO(dto);
        RecordErrorHandlingConfigDTO ref = erc.getRecordErrorHandlingConfigDTO();
        assertEquals(dto.getErrorTableName(), ref.getErrorTableName());
    }

    @Test
    public void testErrorDtoFrom() {
        RecordErrorHandlingConfigDTO dto = new RecordErrorHandlingConfigDTO();
        dto.setErrorTableName("LOL_ERROR_TABLE");
        StartStreamRequestDTO startDto = new StartStreamRequestDTO();
        startDto.setRecordErrorHandlingConfig(dto);
        ErrorRecordsConfig erc = ErrorRecordsConfig.from(startDto);
        assertEquals("LOL_ERROR_TABLE", erc.getRecordErrorHandlingConfigDTO().getErrorTableName());
    }


}
