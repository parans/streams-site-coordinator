package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "ConsumeTaskStatus",
        description = "Worker Consume Taks Status")
public class ConsumeTaskStatusDTO {
    public enum Status {FULL,ERROR,CURRENT}
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID to correlate status with original Task")
    private String taskId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID representing the stream that will be involved in the transfer")
    private String streamId;

    @NotBlank
    @Schema(example = "CURRENT",
            description = "One of: ERROR,  FULL, or CURRENT")
    private Status consumeStatus;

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

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public Status getConsumeStatus() {
        return consumeStatus;
    }

    public void setConsumeStatus(Status consumeStatus) {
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

    @Override
    public String toString() {
        return "ConsumeTaskStatusDTO{" +
                "taskId='" + taskId + '\'' +
                ", streamId='" + streamId + '\'' +
                ", consumeStatus=" + consumeStatus +
                ", consumeError='" + consumeError + '\'' +
                ", consumeCount=" + consumeCount +
                ", consumeSize=" + consumeSize +
                '}';
    }
}
