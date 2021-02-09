package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.List;

@Schema(
        name = "TargetTableConf",
        description = "Details of target database table and its data schema/rules")
public class TargetTableConfDTO {
    @NotBlank(message="TargetTableConf->tableName should not be blank")
    @Schema(name = "tableName",
            example = "MY_TABLE",
            description = "Database table name")
    private String tableName;

    @NotNull(message="TargetTableConf->mappingRules should not be null")
    @Schema(name = "mappingRules",
            example = "[{\"allowBlank\":\"blank\",\"dataTypeCode\":12,\"targetColumn\":    \"Event_Id\",\"maxValue\":0,\"dataType\":\"VARCHAR\",\"precision\":0,\"length\":50,\"scale\":0,\"propertyPath\":    \"event.Event_Id\",\"errorHandling\":\"use default value\",\"formatting\":\"\"},{\"allowBlank\":\"blank\",\"dataTypeCode\":4,    \"targetColumn\":\"Venue_Id\",\"maxValue\":0,\"dataType\":\"INTEGER\",\"precision\":10,\"length\":0,\"scale\":0,    \"propertyPath\":\"event.Venue_Id\",\"errorHandling\":\"use default value\",\"formatting\":\"\"},    {\"allowBlank\":\"blank\",\"dataTypeCode\":12,\"targetColumn\":\"First_Name\",\"maxValue\":0,\"dataType\":\"VARCHAR\"    ,\"precision\":0,\"length\":250,\"scale\":0,\"propertyPath\":\"event.First_Name\",\"errorHandling\":\"use default value\",    \"formatting\":\"\"}]",
            description = "Mapping rules for stream record field mapping with db table column")
    private List<RecordFieldTranslationRuleDTO> mappingRules;

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    public List<RecordFieldTranslationRuleDTO> getMappingRules() {
        return mappingRules;
    }

    public void setMappingRules(List<RecordFieldTranslationRuleDTO> mappingRules) {
        this.mappingRules = mappingRules;
    }
}
