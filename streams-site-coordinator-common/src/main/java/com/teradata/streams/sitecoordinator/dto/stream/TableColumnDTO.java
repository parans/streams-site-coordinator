package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "TableColumn",
        description = "Column metadata")
public class TableColumnDTO {
    @NotBlank
    @Schema(example = "EVENT_ID",
            description = "The name of the column")
    private String name;

    @NotBlank
    @Schema(example = "8",
            description = "The QueryGrid global type associated with the column")
    private Integer type;

    @NotBlank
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

    public Integer getType() {
        return type;
    }

    public void setType(Integer type) {
        this.type = type;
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
}

