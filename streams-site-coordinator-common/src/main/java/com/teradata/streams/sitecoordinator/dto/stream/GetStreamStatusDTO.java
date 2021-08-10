package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;

@Schema(
        name = "StreamStatus",
        description = "Stream Status"
)
public class GetStreamStatusDTO {
    @NotNull
    @Schema(
            description = "Current Status of the Stream",
            example = "ERROR"
    )
    private String status;

    @Schema(
            description = "Error which caused stream to stop.",
            example = "CONSUMER_CONFIG_ERROR"
    )
    private String error;

    @Schema(
            description = "Stream status info eg, Error messages or Info messages",
            example = "Error reading field version"
    )
    private String message;

    public String getStatus() {
        return this.status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getError() {
        return this.error;
    }

    public void setError(String error) {
        this.error = error;
    }

    public String getMessage() {
        return this.message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public String toString() {
        return "GetStreamStatusDto(status=" + this.getStatus() + ", error=" + this.getError()
                + ", message=" + this.getMessage() + ")";
    }
}
