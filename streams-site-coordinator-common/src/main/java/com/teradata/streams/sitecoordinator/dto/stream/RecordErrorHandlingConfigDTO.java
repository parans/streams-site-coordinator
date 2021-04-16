package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;

@Schema(
        name = "RecordErrorHandlingConfig",
        description = "Error Handling configuration for processing stream records")
public class RecordErrorHandlingConfigDTO {
    @NotNull(message = "RecordErrorHandlingConfig->errorThresholdPercentForNotification should not be null")
    @Schema(name = "errorThresholdPercentForNotification",
            example = "10",
            description = "error count percentage threshold to trigger notification")
    private Integer errorThresholdPercentForNotification;

    @NotNull(message = "RecordErrorHandlingConfig->errorThresholdPercentForStopStream should not be null")
    @Schema(name = "errorThresholdPercentForStopStream",
            example = "50",
            description = "error count percentage threshold to trigger stop stream")
    private Integer errorThresholdPercentForStopStream;

    @Schema(name = "errorTableName",
            example = "EVENT_ERRORS_TABLE",
            description = "Name of db table to which to write records that fail in shredding stage")
    private String errorTableName;

    public Integer getErrorThresholdPercentForNotification() {
        return errorThresholdPercentForNotification;
    }

    public void setErrorThresholdPercentForNotification(Integer errorThresholdPercentForNotification) {
        this.errorThresholdPercentForNotification = errorThresholdPercentForNotification;
    }

    public Integer getErrorThresholdPercentForStopStream() {
        return errorThresholdPercentForStopStream;
    }

    public void setErrorThresholdPercentForStopStream(Integer errorThresholdPercentForStopStream) {
        this.errorThresholdPercentForStopStream = errorThresholdPercentForStopStream;
    }

    public String getErrorTableName() {
        return errorTableName;
    }

    public void setErrorTableName(String errorTableName) {
        this.errorTableName = errorTableName;
    }

    @Override
    public String toString() {
        return "RecordErrorHandlingConfigDTO{" +
                "errorThresholdPercentForNotification=" + errorThresholdPercentForNotification +
                ", errorThresholdPercentForStopStream=" + errorThresholdPercentForStopStream +
                ", errorTableName='" + errorTableName + '\'' +
                '}';
    }
}
