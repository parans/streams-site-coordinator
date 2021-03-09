package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.Date;
import java.util.Map;

@Schema(
        name = "IngestTransferTaskStatus",
        description = "Ingest worker's transfer task status")
public class IngestTransferTaskStatusDTO {
    public enum Status {SUCCESS,FAILURE}
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID")
    private String taskId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID representing the stream that will be involved in the transfer")
    private String streamId;

    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "A unique ID associated with the QueryGrid query")
    private String queryId;

    @NotBlank
    @Schema(example = "SUCCESS",
            description = "SUCCESS or FAILED")
    private Status transferStatus;

    @NotBlank
    @Schema(example = "no error",
            description = "Error message if status is failed")
    private String transferError;

    @NotBlank
    @Schema(example = "10242122",
            description = "The number of bytes transferred")
    private Long transferredBytes;

    @NotBlank
    @Schema(example = "1024",
            description = "The number of records transferred")
    private Long transferredCount;

    @NotBlank
    @Schema(example = "2021-01-26T15:52:32.119Z",
            description = "The start time of operation in ISO-8601 format")
    private Date startTime;

    @NotBlank
    @Schema(example = "2021-01-26T15:52:34.002Z",
            description = "The end time of the operation in ISO-8601 format")
    private Date endTime;

    @NotBlank
    @Schema(example = "{\"0\":\"100000\",\"1\":\"100000\",\"2\":\"0\"}",
            description = "The offsets associated with the last successfully transferred records")
    private Map<String, String> transferredOffsets;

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

    public String getQueryId() {
        return queryId;
    }

    public void setQueryId(String queryId) {
        this.queryId = queryId;
    }

    public Status getTransferStatus() {
        return transferStatus;
    }

    public void setTransferStatus(Status transferStatus) {
        this.transferStatus = transferStatus;
    }

    public String getTransferError() {
        return transferError;
    }

    public void setTransferError(String transferError) {
        this.transferError = transferError;
    }

    public Long getTransferredBytes() {
        return transferredBytes;
    }

    public void setTransferredBytes(Long transferredBytes) {
        this.transferredBytes = transferredBytes;
    }

    public Long getTransferredCount() {
        return transferredCount;
    }

    public void setTransferredCount(Long transferredCount) {
        this.transferredCount = transferredCount;
    }

    public Date getStartTime() {
        return startTime;
    }

    public void setStartTime(Date startTime) {
        this.startTime = startTime;
    }

    public Date getEndTime() {
        return endTime;
    }

    public void setEndTime(Date endTime) {
        this.endTime = endTime;
    }

    public Map<String, String> getTransferredOffsets() {
        return transferredOffsets;
    }

    public void setTransferredOffsets(Map<String, String> transferredOffsets) {
        this.transferredOffsets = transferredOffsets;
    }
}
