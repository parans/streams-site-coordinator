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
    private boolean isPrimaryKeyColumn;
    private Integer characterType;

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

    public boolean isPrimaryKeyColumn() {
        return isPrimaryKeyColumn;
    }

    public void setPrimaryKeyColumn(boolean primaryKeyColumn) {
        isPrimaryKeyColumn = primaryKeyColumn;
    }
  
    public Integer getCharacterType() {
        return this.characterType;
    }

    public void setCharacterType(int characterType) {
        this.characterType = characterType;
    }

    @Override
    public String toString() {
        StringBuffer stringBuffer = new StringBuffer("DBTableColumnMetadata{");
        stringBuffer.append("name=\'").append(name).append("\'");
        stringBuffer.append(", sqlType=\'").append(sqlType).append("\'");
        stringBuffer.append(", sqlTypeCode=").append(sqlTypeCode);
        stringBuffer.append(", nullable=").append(nullable);
        stringBuffer.append(", precision=").append(precision);
        stringBuffer.append(", scale=").append(scale);
        stringBuffer.append(", length=").append(length);
        stringBuffer.append(", maxLengthInBytes=").append(maxLengthInBytes);
        stringBuffer.append(", characterType=").append(characterType);
        stringBuffer.append(", isPrimaryKeyColumn=").append(isPrimaryKeyColumn);
        return stringBuffer.toString();
    }
}
