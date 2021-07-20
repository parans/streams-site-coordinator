package com.teradata.streams.sitecoordinator.models;

/**
 * DB Table Column metadata for validating translation rules
 */
public class DBTableColumnMetadata {
    private String name;
    private String sqlType;
    private Integer sqlTypeCode;
    private Boolean nullable;
    private Integer precision;
    private Integer scale;
    private Integer length;
    private Integer maxLengthInBytes;
    private Integer charType;

    public DBTableColumnMetadata(String name, String sqlType, Integer sqlTypeCode, Boolean nullable, Integer precision
            , Integer scale, Integer length) {
        this.name = name;
        this.sqlType = sqlType;
        this.sqlTypeCode = sqlTypeCode;
        this.nullable = nullable;
        this.precision = precision;
        this.scale = scale;
        this.length = length;
    }

    public String getName() {
        return name;
    }

    public String getSqlType() {
        return sqlType;
    }

    public Integer getSqlTypeCode() {
        return sqlTypeCode;
    }

    public Boolean getNullable() {
        return nullable;
    }

    public Integer getPrecision() {
        return precision;
    }

    public Integer getScale() {
        return scale;
    }

    public Integer getLength() {
        return length;
    }

    public void setLength(Integer length) {
        this.length = length;
    }

    public Integer getMaxLengthInBytes() {
        return maxLengthInBytes;
    }

    public void setMaxLengthInBytes(Integer maxLengthInBytes) {
        this.maxLengthInBytes = maxLengthInBytes;
    }

    public Integer getCharacterType() {
        return this.charType;
    }

    public void setCharacterType(int charType) {
        this.charType = charType;
    }

    @Override
    public String toString() {
        return "DBTableColumnMetadata{" +
                "name='" + name + '\'' +
                ", sqlType='" + sqlType + '\'' +
                ", sqlTypeCode=" + sqlTypeCode +
                ", nullable=" + nullable +
                ", precision=" + precision +
                ", scale=" + scale +
                ", length=" + length +
                ", maxLengthInBytes=" + maxLengthInBytes +
                '}';
    }
}
