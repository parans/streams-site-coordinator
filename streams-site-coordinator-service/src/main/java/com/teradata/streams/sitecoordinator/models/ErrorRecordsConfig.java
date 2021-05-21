package com.teradata.streams.sitecoordinator.models;

import java.util.ArrayList;
import java.util.List;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.util.SqlTypeUtil;

public class ErrorRecordsConfig {
    
    private RecordErrorHandlingConfigDTO recordErrorHandlingConfigDTO;
    
    private static final List<RecordFieldTranslationRuleDTO> transformationRules;
    
    static {
        transformationRules = new ArrayList<>();
        transformationRules.add(new RecordFieldTranslationRuleDTO("RecordTimestamp", "TIMESTAMP", true, 0));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Contents", "BLOB", true, 1024_000));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Topic", "VARCHAR", true, 36));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Partition", "VARCHAR", true, 16));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Offset", "VARCHAR", true, 36));
        transformationRules.add(new RecordFieldTranslationRuleDTO("SystemId", "VARCHAR", true, 64));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorType", "VARCHAR", true, 64));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorMessage", "VARCHAR", true, 255));
        //transformationRules.add(new RecordFieldTranslationRuleDTO("BatchId", "VARCHAR", true, 36));
    }



    public List<RecordFieldTranslationRuleDTO> getTransformationRules() {
       return transformationRules;
    }
    
    public static ErrorRecordsConfig from(StartStreamRequestDTO startStreamRequestDTO){
        ErrorRecordsConfig erc = new ErrorRecordsConfig();
        erc.setRecordErrorHandlingConfigDTO(startStreamRequestDTO.getRecordErrorHandlingConfig());
        return erc;
    }

    public RecordErrorHandlingConfigDTO getRecordErrorHandlingConfigDTO() {
        return recordErrorHandlingConfigDTO;
    }

    public void setRecordErrorHandlingConfigDTO(RecordErrorHandlingConfigDTO recordErrorHandlingConfigDTO) {
        this.recordErrorHandlingConfigDTO = recordErrorHandlingConfigDTO;
    }
}
