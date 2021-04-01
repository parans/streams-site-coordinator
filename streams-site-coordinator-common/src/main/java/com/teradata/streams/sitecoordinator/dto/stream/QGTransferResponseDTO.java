package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;

@Schema(
        name = "QGTransferResponse",
        description = "Query Grid Transfer Response")
public class QGTransferResponseDTO {
    public enum STATUS {SUCCESS, IN_PROGRESS, FAILED}
    @NotNull
    @Schema(example = "IN_PROGRESS",
            description = "One of:  SUCCESS, IN_PROGRESS (poll again for status), FAILED")
    private STATUS status;

    @Schema(example = "ingest in progress",
            description = "Error message if status is failed")
    private String error;
    @Schema(example = "1000",
            description = "The number of records inserted into SQL if status == SUCCESS")
    private long insertCount;

    public long getInsertCount() {
        return insertCount;
    }

    public void setInsertCount(long insertCount) {
        this.insertCount = insertCount;
    }

    public STATUS getStatus() {
        return status;
    }

    public void setStatus(STATUS status) {
        this.status = status;
    }

    public String getError() {
        return error;
    }

    public void setError(String error) {
        this.error = error;
    }

    @Override
    public String toString() {
        return "QGTransferResponseDTO{" +
                "status=" + status +
                ", error='" + error + '\'' +
                ", insertCount=" + insertCount +
                '}';
    }
}
