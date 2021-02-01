package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "ConsumeTaskStatus",
        description = "Worker Consume Taks Status")
public class ConsumeTaskStatusDTO {
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID to correlate status with original Task")
    private String taskId;

    @NotBlank
    @Schema(example = "CURRENT",
            description = "One of: ERROR,  FULL, or CURRENT")
    private String consumeStatus;

    @Schema(example = "no error",
            description = "Error message if status is ERROR")
    private String consumeError;

    @NotBlank
    @Schema(example = "99929922",
            description = "The number of records ready for ingest")
    private Long consumeCount;

    @NotBlank
    @Schema(example = "102410232",
            description = "The number of bytes ready for ingest")
    private Long consumeSize;

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public String getConsumeStatus() {
        return consumeStatus;
    }

    public void setConsumeStatus(String consumeStatus) {
        this.consumeStatus = consumeStatus;
    }

    public String getConsumeError() {
        return consumeError;
    }

    public void setConsumeError(String consumeError) {
        this.consumeError = consumeError;
    }

    public Long getConsumeCount() {
        return consumeCount;
    }

    public void setConsumeCount(Long consumeCount) {
        this.consumeCount = consumeCount;
    }

    public Long getConsumeSize() {
        return consumeSize;
    }

    public void setConsumeSize(Long consumeSize) {
        this.consumeSize = consumeSize;
    }
}
