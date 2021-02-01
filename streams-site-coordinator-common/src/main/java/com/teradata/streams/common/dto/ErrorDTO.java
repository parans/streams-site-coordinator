package com.teradata.streams.common.dto;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.Date;

@Schema(
        name = "Error",
        description = "Api Error")
public class ErrorDTO {
    @NotBlank

    @Schema(example = "2021-01-26T15:52:34.119Z")

    private java.util.Date timestamp;

    @NotBlank

    @Schema(example = "api error")

    private String message;

    public Date getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Date timestamp) {
        this.timestamp = timestamp;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}