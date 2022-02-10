package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;

@Schema(
        name = "IngestTransferTaskStatus",
        description = "Ingest worker's transfer task status")
public class IngestTransferTaskStatusDTO {
    public enum Status {SUCCESS, FAILURE}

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

    @Schema(example = "SUCCESS",
            description = "SUCCESS or FAILED")
    private Status transferStatus;

    @Schema(example = "no error",
            description = "Error message if status is failed")
    private String transferError;

    @Schema(example = "10242122",
            description = "The number of bytes transferred")
    private Long transferredBytes;

    @Schema(example = "1024",
            description = "The number of records transferred")
    private Integer transferredCount;

    @Schema(example = "123",
            description = "Total Duration for QG Transfer for the query at the worker")
    private Long durationMs;

    @NotNull
    @Schema(example = "{\"0\":\"100000\",\"1\":\"100000\",\"2\":\"0\"}",
            description = "The offsets associated with the last successfully transferred records")
    private Map<String, String> transferredOffsets;

    @Schema(example = "1630362292893",
            description = "Milliseconds since epoch for the oldest record that was exported")
    private Long oldestTimestampMs;
    
    @Schema(example = "1630362292893",
            description = "Average milliseconds since epoch for the records that were exported")
    private Long averageTimestampMs;

    @Schema(example = "1630362292893",
            description = "Milliseconds since epoch for the time at which the oldest record was read " +
                    "from the event streaming system")
    private Long oldestReadTimestampMs;
    
    public Integer getExportedRecordBatches() {
        return exportedRecordBatches;
    }

    public void setExportedRecordBatches(Integer exportedRecordBatches) {
        this.exportedRecordBatches = exportedRecordBatches;
    }

    @Schema(example = "55",
            description = "Number of batches exported")
    private Integer exportedRecordBatches;

    @Override
    public String toString() {
        return "IngestTransferTaskStatusDTO{" +
                "taskId='" + taskId + '\'' +
                ", streamId='" + streamId + '\'' +
                ", queryId='" + queryId + '\'' +
                ", transferStatus=" + transferStatus +
                ", transferError='" + transferError + '\'' +
                ", transferredBytes=" + transferredBytes +
                ", transferredCount=" + transferredCount +
                ", durationMs=" + durationMs +
                ", transferredOffsets=" + transferredOffsets +
                ", oldestTimestampMs=" + oldestTimestampMs + 
                ", averageTimestampMs=" + averageTimestampMs +
                ", oldestReadTimestampMs=" + oldestReadTimestampMs +
                ", exportedRecordBatches=" + exportedRecordBatches +
                '}';
    }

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

    public Integer getTransferredCount() {
        return transferredCount;
    }

    public void setTransferredCount(Integer transferredCount) {
        this.transferredCount = transferredCount;
    }

    public Long getDurationMs() {
        return durationMs;
    }

    public void setDurationMs(Long durationMs) {
        this.durationMs = durationMs;
    }

    public Map<String, String> getTransferredOffsets() {
        return transferredOffsets;
    }

    public void setTransferredOffsets(Map<String, String> transferredOffsets) {
        this.transferredOffsets = transferredOffsets;
    }

    public Long getOldestTimestampMs() {
        return oldestTimestampMs;
    }

    public void setOldestTimestampMs(Long oldestTimestampMs) {
        this.oldestTimestampMs = oldestTimestampMs;
    }

    public Long getAverageTimestampMs() {
        return averageTimestampMs;
    }

    public void setAverageTimestampMs(Long averageTimestampMs) {
        this.averageTimestampMs = averageTimestampMs;
    }

    public Long getOldestReadTimestampMs() {
        return oldestReadTimestampMs;
    }

    public void setOldestReadTimestampMs(Long oldestReadTimestampMs) {
        this.oldestReadTimestampMs = oldestReadTimestampMs;
    }
}
