package com.teradata.streams.common.dto;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.time.Instant;
import java.util.List;

@Schema(
        name = "Error",
        description = "Api Error")
public class ErrorDTO {
    @NotBlank
    @Schema(example = "2021-01-26T15:52:34.119Z",name = "timestamp")
    private Instant timestamp;

    @NotBlank
    @Schema(example = "api error",name = "message")
    private String message;

    @Schema(example = "[\"some error\"]",name = "details")
    private List<String> details;

    public ErrorDTO() {
        this.timestamp = Instant.now();
    }

    public List<String> getDetails() {
        return details;
    }

    public void setDetails(List<String> details) {
        this.details = details;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    @Override
    public String toString() {
        return "ErrorDTO{" +
                "timestamp=" + timestamp +
                ", message='" + message + '\'' +
                ", details=" + details +
                '}';
    }
}