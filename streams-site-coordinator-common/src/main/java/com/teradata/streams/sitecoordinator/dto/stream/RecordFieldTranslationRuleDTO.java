package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

// @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-254] Externalize the validation messages to message.properties
@Schema(
        name = "RecordFieldTranslationRule",
        description = "Translation rule for mapping Record field to Table Column")
public class RecordFieldTranslationRuleDTO {
    @Schema(name = "propertyPath",
            example = "event.event_time",
            defaultValue = "",
            description = "JSON path of this field used when record format is JSON")
    private String propertyPath;

    @Schema(name = "propertyIndex",
            example = "1",
            defaultValue = "-1",
            description = "The row index of this field used when record format is CSV. First row = 1")
    private Integer propertyIndex;

    @NotBlank(message = "RecordFieldTranslationRule->targetColumn should not be blank")
    @Schema(name = "targetColumn",
            example = "EVENT_DT",
            description = "the target column")
    private String targetColumn;

    @NotBlank(message = "RecordFieldTranslationRule->dataType should not be blank")
    @Schema(name = "dataType",
            example = "DATE",
            description = "The SQLType of the target column")
    private String dataType;

    @Schema(name = "dataTypeCode",
            example = "91",
            description = "The SQLType code for the data type")
    private Integer dataTypeCode;

    @Schema(name = "allowBlank",
            example = "false",
            defaultValue = "false",
            description = "allow the value to be blank in the source record")
    private Boolean allowBlank;

    @Schema(name = "format",
            example = "DD-MM-YY",
            description = "format for date and numeric fields")
    private String format;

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
            description = "maximum allowable value of the column for numeric/date data types")
    private String maxValue;

    @Schema(name = "minValue",
            example = "0.0",
            description = "minimum allowable value of the column for numeric/date data types")
    private String minValue;

    public Integer getPropertyIndex() {
        return propertyIndex;
    }

    public void setPropertyIndex(Integer propertyIndex) {
        this.propertyIndex = propertyIndex;
    }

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

    public Boolean getAllowBlank() {
        return allowBlank;
    }

    public void setAllowBlank(Boolean allowBlank) {
        this.allowBlank = allowBlank;
    }

    public String getFormat() {
        return format;
    }

    public void setFormat(String format) {
        this.format = format;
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

    public String getMaxValue() {
        return maxValue;
    }

    public void setMaxValue(String maxValue) {
        this.maxValue = maxValue;
    }

    public String getMinValue() {
        return minValue;
    }

    public void setMinValue(String minValue) {
        this.minValue = minValue;
    }

    @Override
    public String toString() {
        return "RecordFieldTranslationRuleDTO{" +
                "propertyPath='" + propertyPath + '\'' +
                ", propertyIndex=" + propertyIndex +
                ", targetColumn='" + targetColumn + '\'' +
                ", dataType='" + dataType + '\'' +
                ", dataTypeCode=" + dataTypeCode +
                ", allowBlank=" + allowBlank +
                ", format='" + format + '\'' +
                ", precision=" + precision +
                ", scale=" + scale +
                ", length=" + length +
                ", maxValue='" + maxValue + '\'' +
                ", minValue='" + minValue + '\'' +
                '}';
    }
}
