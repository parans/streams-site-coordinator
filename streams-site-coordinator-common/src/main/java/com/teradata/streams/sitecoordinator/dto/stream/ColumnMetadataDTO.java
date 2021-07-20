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
    private String sqlType;

    @Schema(example = "20",
            description = "The length of the column")
    private Integer length;

    @Schema(example = "0",
            description = "The total precision associated with the column (e.g. number of digits on both sides of decimal point)")
    private Integer precision;

    @Schema(example = "0",
            description = "The scale associated with the column (e.g. the number of digits on the right side of the decimal point)")
    private Integer scale;

    @Schema(example = "1",
            description = "The character type is returned by TD DB via the HELP TABLE query. It represents the charset used in the column")
    private Integer characterType;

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
                ", Length=" + length +
                ", Precision=" + precision +
                ", Scale=" + scale +
                '}';
    }

    public String getSqlType() {
        return sqlType;
    }

    public void setSqlType(String sqlType) {
        this.sqlType = sqlType;
    }

    public Integer getLength() {
        return length;
    }

    public void setLength(Integer length) {
        this.length = length;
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

    public Integer getCharacterType() {
        return characterType;
    }

    public void setCharacterType(Integer characterType) {
        this.characterType = characterType;
    }


    //  checks if its one of the textual types
    private static boolean isTextualType(String type) {
        if(type.equalsIgnoreCase("CHAR") 
            || type.equalsIgnoreCase("VARCHAR")) {
                return true;
        }
        return false;
    }


    public ColumnMetadataDTO(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO){

        // if textual type then we need to multiply by 2
        // because QueryGrid treats all Strings as 16-bit Unicode characters
        // refer https://teraworks.teradata.com/display/QueryGrid/QueryGrid+2.0+Connector+SDK+Guide#QueryGrid2.0ConnectorSDKGuide-Datatypemapping
       if(isTextualType(recordFieldTranslationRuleDTO.getDataType())) {
            this.setLength(recordFieldTranslationRuleDTO.getMaxLengthInBytes());
        } else {
            this.setLength(recordFieldTranslationRuleDTO.getMaxLength());
        }

        this.setName(recordFieldTranslationRuleDTO.getTargetColumn());
        this.setSqlType(recordFieldTranslationRuleDTO.getDataType());
        this.setPrecision(recordFieldTranslationRuleDTO.getPrecision());
        this.setScale(recordFieldTranslationRuleDTO.getScale());
        this.setCharacterType(recordFieldTranslationRuleDTO.getCharacterType());
    }
    public static ColumnMetadataDTO from(RecordFieldTranslationRuleDTO recordFieldTranslationRuleDTO){
        return  new ColumnMetadataDTO(recordFieldTranslationRuleDTO);
    }
}

