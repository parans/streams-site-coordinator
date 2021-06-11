package com.teradata.streams.sitecoordinator.models;

import java.util.List;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO;

public class ShreddingConfig {
    private StreamRecordParsingConfigDTO streamRecordParsingConfigDTO;
    private List<RecordFieldTranslationRuleDTO> transformationRules;

    public StreamRecordParsingConfigDTO getStreamRecordParsingConfigDTO() {
        return streamRecordParsingConfigDTO;
    }

    public void setStreamRecordParsingConfigDTO(StreamRecordParsingConfigDTO streamRecordParsingConfigDTO) {
        this.streamRecordParsingConfigDTO = streamRecordParsingConfigDTO;
    }

    public List<RecordFieldTranslationRuleDTO> getTransformationRules() {
        return transformationRules;
    }

    public void setTransformationRules(List<RecordFieldTranslationRuleDTO> transformationRules) {
        this.transformationRules = transformationRules;
        // For QUERYGRID Load Utilities only. QueryGrid requires length to be in BYTES
        // If adding future loading mechanisms do not require this length in BYTES, then 
        // this must be refactored and a "loadMech" type parameter should be added to the 
        // StartStream Request
        if (this.transformationRules != null) {
            for (RecordFieldTranslationRuleDTO rule : this.transformationRules) {
                if (rule.getMaxLength() != null) {
                    int lengthInBytes = rule.getMaxLength() * 2;
                    rule.setMaxLength(lengthInBytes);
                }
            }
        }
    }
    
    public static ShreddingConfig from(StartStreamRequestDTO startStreamRequestDTO){
        return  new ShreddingConfig(){{
            this.setStreamRecordParsingConfigDTO(startStreamRequestDTO.getStreamRecordParsingConfig());
            this.setTransformationRules(startStreamRequestDTO.getTransformationRules());
        }};
    }
}
