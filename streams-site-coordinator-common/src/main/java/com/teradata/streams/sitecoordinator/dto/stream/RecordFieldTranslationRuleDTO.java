package com.teradata.streams.sitecoordinator.dto.stream;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "RecordFieldTranslationRule",
        description = "Translation rule for mapping Record field to Table Column")
public class RecordFieldTranslationRuleDTO {
    @Schema(name = "propertyPath",
            example = "event.event_time",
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

    @Schema(name = "required",
            example = "false",
            defaultValue = "false",
            description = "if required then the value needs to be not null")
    private Boolean required;

    @Schema(name = "format",
            example = "DD-MM-YY",
            description = "format for date and numeric fields")
    private String format;

    @Schema(name = "minLength",
            example = "8",
            description = "the minimum valid length for text and byte array data types")
    private Integer minLength;

    @Schema(name = "maxLength",
            example = "128",
            description = "the maximum valid length for text and byte array data types")
    private Integer maxLength;

    @Schema(name = "minValue",
            example = "0.0",
            description = "minimum valid value of the column for numeric and date time data types")
    private String minValue;

    /**
     * SQL code used internally for mapping SQL Datatype code  to QG Data type code
     * We are currently using the response metadata of the query "SELECT * FROM TARGET_TABLE"
     * to determine the ResultsetMetadata.getColumnTypeCode(ix)  to get sql type  of various columns and then
     * using the below mapping to determine the QG Global type for that column .
     *
     * @see <a href="https://github.td.teradata.com/querygrid/connectors/blob/master/PostgresqlConnector/RemoteConnector/src/main/java/com/teradata/querygrid/qgc/postgresql/remote/PostgresqlUtils.java#L58">Postgres Connector -> QG Type mapping</a>
     * @see <a href="https://docs.oracle.com/javase/8/docs/api/java/sql/ResultSetMetaData.html#getColumnType-int-">Resultset Column Type</a>
     * <p>
     * Perhaps a better approach is to use the Query <code>SELECT * FROM DBC.COLUMNS WHERE TableName = [TABLENAME] and DatabaseName = [DBNAME]</code>
     * and then map the resulting ColumnType for each column using the below mapping
     * @see <a href="https://github.td.teradata.com/querygrid/connectors/blob/master/TeradataConnector/RemoteConnector/src/main/java/com/teradata/querygrid/qgc/td/DatatypeConverter.java">Teradata Data Type to QG Type Map</a>
     */
    @Schema(name = "dataTypeCode",
            example = "12",
            description = "internal field")
    private Integer dataTypeCode;

    /**
     * Used internally between the site coordinator and worker (populated from target table)
     */
    private Integer precision;

    /**
     * Used internally between the site coordinator and worker (populated from target table)
     */
    private Integer scale;

    /**
     * Flag to indicate whether this rule is valid for target DB table column
     * This flag is populated in the validation stage and used internally during start stream process
     */
    @JsonIgnore
    private boolean ruleValid;

    /**
     * validation error details in case this rule fails validation
     * This field is populated in the validation stage and used internally during start stream process
     */
    @JsonIgnore
    private String validationError;

    /**
     * Max length in bytes field, populated by read TD DB, will be used during QG export of data
     */
    private Integer maxLengthInBytes;

    /**
     * Character Type field, populated by read TD DB and represents the CHARSET used in the TD database, will be used during QG optimization during export of data
     */
    private Integer characterType;

    @Schema(name = "maxValue",
            example = "99999.0",
            description = "maximum valid value of the column for numeric and date time data types")
    private String maxValue;


    public RecordFieldTranslationRuleDTO() {
    }

    public RecordFieldTranslationRuleDTO(@NotBlank(message =
            "RecordFieldTranslationRule->targetColumn should not be blank") String targetColumn,
                                         @NotBlank(message =
                                                 "RecordFieldTranslationRule->dataType should not be blank") String dataType,
                                         Boolean required,
                                         Integer maxLength) {
        this.targetColumn = targetColumn;
        this.dataType = dataType;
        this.required = required;
        this.maxLength = maxLength;
    }

    public RecordFieldTranslationRuleDTO(@NotBlank(message =
            "RecordFieldTranslationRule->targetColumn should not be blank") String targetColumn,
                                         @NotBlank(message =
                                                 "RecordFieldTranslationRule->dataType should not be blank") String dataType,
                                         Boolean required,
                                         Integer maxLength,
                                         Integer dataTypeCode, Integer characterType) {
        this.targetColumn = targetColumn;
        this.dataType = dataType;
        this.required = required;
        this.maxLength = maxLength;
        this.dataTypeCode = dataTypeCode;
        this.characterType = characterType;
    }


    @Override
    public String toString() {
        return "RecordFieldTranslationRuleDTO{" +
                "propertyPath='" + propertyPath + '\'' +
                ", propertyIndex=" + propertyIndex +
                ", targetColumn='" + targetColumn + '\'' +
                ", dataType='" + dataType + '\'' +
                ", required=" + required +
                ", format='" + format + '\'' +
                ", precision=" + precision +
                ", scale=" + scale +
                ", minLength=" + minLength +
                ", maxLength=" + maxLength +
                ", minValue='" + minValue + '\'' +
                ", dataTypeCode=" + dataTypeCode +
                ", ruleValid=" + ruleValid +
                ", validationError='" + validationError + '\'' +
                ", maxValue='" + maxValue + '\'' +
                ", maxLengthInBytes='" + maxLengthInBytes + '\'' +
                '}';
    }

    public boolean isRuleValid() {
        return ruleValid;
    }

    public void setRuleValid(boolean ruleValid) {
        this.ruleValid = ruleValid;
    }

    public String getValidationError() {
        return validationError;
    }

    public void setValidationError(String validationError) {
        this.validationError = validationError;
    }

    public Integer getMinLength() {
        return minLength;
    }

    public void setMinLength(Integer minLength) {
        this.minLength = minLength;
    }

    public Integer getMaxLength() {
        return maxLength;
    }

    public void setMaxLength(Integer maxLength) {
        this.maxLength = maxLength;
    }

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

    public Boolean getRequired() {
        return required;
    }

    public void setRequired(Boolean required) {
        this.required = required;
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

    public Integer getMaxLengthInBytes() {
        return maxLengthInBytes;
    }

    public void setMaxLengthInBytes(Integer maxLengthInBytes) {
        this.maxLengthInBytes = maxLengthInBytes;
    }

    public Integer getCharacterType() {
        return characterType;
    }

    public void setCharacterType(Integer characterType) {
        this.characterType = characterType;
    }
}
