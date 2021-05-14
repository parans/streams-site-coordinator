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
        transformationRules.add(new RecordFieldTranslationRuleDTO("RecordTimestamp", SqlTypeUtil.SqlTypeReference.TIMESTAMP.getType()
                , true, SqlTypeUtil.SqlTypeReference.TIMESTAMP.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Contents", SqlTypeUtil.SqlTypeReference.BLOB.getType()
                , true, SqlTypeUtil.SqlTypeReference.BLOB.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Topic", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Partition", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("Offset", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("SystemId", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorType", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
        transformationRules.add(new RecordFieldTranslationRuleDTO("ErrorMessage", SqlTypeUtil.SqlTypeReference.VARCHAR.getType()
                , true, SqlTypeUtil.SqlTypeReference.VARCHAR.getMaxLength()));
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
