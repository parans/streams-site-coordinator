package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "TableColumn",
        description = "Column metadata")
public class ColumnMetadataDTO {
    @NotBlank
    @Schema(example = "EVENT_ID",
            description = "The name of the column")
    private String name;

    @Schema(example = "12",
            description = "SQL Type of the Column")
    private Integer sqlType;

    @Schema(example = "20",
            description = "The length of the column")
    private Integer Length;

    @Schema(example = "0",
            description = "The total precision associated with the column (e.g. number of digits on both sides of decimal point)")
    private Integer Precision;

    @Schema(example = "0",
            description = "The scale associated with the column (e.g. the number of digits on the right side of the decimal point)")
    private Integer Scale;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    @Override
    public String toString() {
        return "ColumnMetadataDTO{" +
                "name='" + name + '\'' +
                ", sqlType=" + sqlType +
                ", Length=" + Length +
                ", Precision=" + Precision +
                ", Scale=" + Scale +
                '}';
    }

    public Integer getSqlType() {
        return sqlType;
    }

    public void setSqlType(Integer sqlType) {
        this.sqlType = sqlType;
    }

    public Integer getLength() {
        return Length;
    }

    public void setLength(Integer length) {
        Length = length;
    }

    public Integer getPrecision() {
        return Precision;
    }

    public void setPrecision(Integer precision) {
        Precision = precision;
    }

    public Integer getScale() {
        return Scale;
    }

    public void setScale(Integer scale) {
        Scale = scale;
    }

    public static ColumnMetadataDTO from(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO){
        return new ColumnMetadataDTO(){{
            this.setLength(recordFieldTranslationRuleDTO.getLength());
            this.setName(recordFieldTranslationRuleDTO.getTargetColumn());
            this.setSqlType(recordFieldTranslationRuleDTO.getDataTypeCode());
            this.setPrecision(recordFieldTranslationRuleDTO.getPrecision());
            this.setScale(recordFieldTranslationRuleDTO.getScale());
        }};

    }
}

