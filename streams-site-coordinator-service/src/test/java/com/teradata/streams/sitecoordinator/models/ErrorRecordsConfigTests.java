package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class ErrorRecordsConfigTests {
    @Test
    void testGetTransformationRules() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        ErrorRecordsConfig errorRecordsConfig = new ErrorRecordsConfig(startStreamRequestDTO.getRecordErrorHandlingConfig());
        List<RecordFieldTranslationRuleDTO> list =
                errorRecordsConfig.getTransformationRules();
        assertNotNull(list);
        assertNotNull(errorRecordsConfig.getRecordErrorHandlingConfigDTO());
        assertEquals(8, errorRecordsConfig.getTransformationRules().size());

    }


    @Test
    public void testErrorDto_verify_error_table() throws IOException {
        StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
        startStreamRequestDTO.getRecordErrorHandlingConfig().setErrorTableName("LOL_ERROR_TABLE");
        ErrorRecordsConfig erc = new ErrorRecordsConfig(startStreamRequestDTO.getRecordErrorHandlingConfig());

        assertEquals("LOL_ERROR_TABLE", erc.getRecordErrorHandlingConfigDTO().getErrorTableName());
    }



}
