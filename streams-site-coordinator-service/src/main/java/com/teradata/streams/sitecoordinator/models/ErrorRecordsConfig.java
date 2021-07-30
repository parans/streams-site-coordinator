package com.teradata.streams.sitecoordinator.models;

import java.util.ArrayList;
import java.util.List;

import com.teradata.streams.sitecoordinator.dto.stream.RecordErrorHandlingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;

public class ErrorRecordsConfig {
    
    private RecordErrorHandlingConfigDTO recordErrorHandlingConfigDTO;

    private List<RecordFieldTranslationRuleDTO> transformationRules;

    public ErrorRecordsConfig(RecordErrorHandlingConfigDTO recordErrorHandlingConfigDTO) {
        this.recordErrorHandlingConfigDTO = recordErrorHandlingConfigDTO;

        List<RecordFieldTranslationRuleDTO> transformationRules = new ArrayList<>();
        transformationRules.add(new RecordFieldTranslationRuleDTO("RecordTimestamp", "TIMESTAMP", true, 10));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Contents", "BLOB", true, 2097088000));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Topic", "VARCHAR", true, 255));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Partition", "VARCHAR", true, 128));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Offset", "VARCHAR", true, 128));
        transformationRules.add(new RecordFieldTranslationRuleDTO("StreamId", "VARCHAR", true, 36));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorType", "VARCHAR", true, 64));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorMessage", "VARCHAR", true, 255));
        this.transformationRules = transformationRules;
    }

    public List<RecordFieldTranslationRuleDTO> getTransformationRules() {
        return transformationRules;
    }
    public RecordErrorHandlingConfigDTO getRecordErrorHandlingConfigDTO() {
        return recordErrorHandlingConfigDTO;
    }

}
