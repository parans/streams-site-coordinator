package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "RecordFieldTranslationRule",
        description = "Translation rule for mapping Record field to Table Column")
public class RecordFieldTranslationRuleDTO {
    // @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-254] Externalize the messages to message.properties
    @NotBlank(message = "RecordFieldTranslationRule->propertyPath should not be blank")
    @Schema(name = "propertyPath",
            example = "event.event_time",
            description = "JSON path to requied value")
    private String propertyPath;

    @NotBlank(message = "RecordFieldTranslationRule->targetColumn should not be blank")
    @Schema(name = "targetColumn",
            example = "EVENT_DT",
            description = "the target column")
    private String targetColumn;

    @NotBlank(message = "RecordFieldTranslationRule->dataType should not be blank")
    @Schema(name = "dataType",
            example = "DATE",
            description = "the data type of the target column")
    private String dataType;

    @Schema(name = "dataTypeCode",
            example = "91",
            description = "The SQL Type code for the data type")
    private Integer dataTypeCode;

    @Schema(name = "allowBlank",
            example = "blank",
            description = "can the value be blank/empty/missing/null")
    private String allowBlank;

    @Schema(name = "formatting",
            example = "DD-MM-YY",
            description = "formatting for dates")
    private String formatting;

    @Schema(name = "precision",
            defaultValue = "0",
            example = "0",
            description = "the precision (n) for number and decimal data_types")
    private Integer precision;

    @Schema(name = "scale",
            defaultValue = "0",
            example = "0",
            description = "the scale (m) for number and decimal data types")
    private Integer scale;

    @Schema(name = "length",
            example = "8",
            description = "the length (n) for char and varchar data types (also functions as max length for these types)")
    private Integer length;

    @Schema(name = "maxValue",
            example = "99999.0",
            description = "max value of the column for numeric data types")
    private Double maxValue;

    public String getPropertyPath() {
        return propertyPath;
    }

    public void setPropertyPath(String propertyPath) {
        this.propertyPath = propertyPath;
    }

    public String getTargetColumn() {
        return targetColumn;
    }

    public void setTargetColumn(String targetColumn) {
        this.targetColumn = targetColumn;
    }

    public String getDataType() {
        return dataType;
    }

    public void setDataType(String dataType) {
        this.dataType = dataType;
    }

    public Integer getDataTypeCode() {
        return dataTypeCode;
    }

    public void setDataTypeCode(Integer dataTypeCode) {
        this.dataTypeCode = dataTypeCode;
    }

    public String getAllowBlank() {
        return allowBlank;
    }

    public void setAllowBlank(String allowBlank) {
        this.allowBlank = allowBlank;
    }

    public String getFormatting() {
        return formatting;
    }

    public void setFormatting(String formatting) {
        this.formatting = formatting;
    }

    public Integer getPrecision() {
        return precision;
    }

    public void setPrecision(Integer precision) {
        this.precision = precision;
    }

    public Integer getScale() {
        return scale;
    }

    public void setScale(Integer scale) {
        this.scale = scale;
    }

    public Integer getLength() {
        return length;
    }

    public void setLength(Integer length) {
        this.length = length;
    }

    public Double getMaxValue() {
        return maxValue;
    }

    public void setMaxValue(Double maxValue) {
        this.maxValue = maxValue;
    }

    @Override
    public String toString() {
        return "RecordFieldTranslationRuleDTO{" +
                "propertyPath='" + propertyPath + '\'' +
                ", targetColumn='" + targetColumn + '\'' +
                ", dataType='" + dataType + '\'' +
                ", dataTypeCode=" + dataTypeCode +
                ", allowBlank='" + allowBlank + '\'' +
                ", formatting='" + formatting + '\'' +
                ", precision=" + precision +
                ", scale=" + scale +
                ", length=" + length +
                ", maxValue=" + maxValue +
                '}';
    }
}
