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
    }
    
    public static ShreddingConfig from(StartStreamRequestDTO startStreamRequestDTO){
        return  new ShreddingConfig(){{
            this.setStreamRecordParsingConfigDTO(startStreamRequestDTO.getStreamRecordParsingConfig());
            this.setTransformationRules(startStreamRequestDTO.getTransformationRules());
        }};
    }
}
