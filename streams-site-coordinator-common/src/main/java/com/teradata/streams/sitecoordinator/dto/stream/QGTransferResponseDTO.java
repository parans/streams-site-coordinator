package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "QGTransferResponse",
        description = "Query Grid Transfer Response")
public class QGTransferResponseDTO {
    @NotBlank
    @Schema(example = "IN_PROGRESS",
            description = "One of:  SUCCESS, IN_PROGRESS (poll again for status), FAILED")
    private String status;

    @NotBlank
    @Schema(example = "I am working on it",
            description = "Error message if status is failed")
    private String error;

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getError() {
        return error;
    }

    public void setError(String error) {
        this.error = error;
    }
}
