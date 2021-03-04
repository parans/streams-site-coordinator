package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;

@Schema(
        name = "StreamStatus",
        description = "Stream Status")
public class StreamStatusDTO {
    @NotBlank
    @Schema(example = "3fa85f64-5717-4562-b3fc-2c963f66afa6",
            description = "Unique Stream Id")
    private String streamId;

    @NotNull
    @Schema(name = "taskId",
            example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "task Id of the Control Plane task that started the stream associated with this status")
    private String taskId;

    @NotNull
    @Schema(example = "CREATED",
            description = "Current Status of the Stream")
    private STATUS status;

    public enum STATUS {
        // @TODO - For facilitating data mapping Use a reference to vantage-streams/streams-api ->
        //  streams-api-common com.teradata.streams.api.external.common.streams.StreamStatus
        CREATED,
        STARTING,
        STARTED,
        STOPPING,
        STOPPED,
        ERROR
    }

    public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }

    public STATUS getStatus() {
        return status;
    }

    public void setStatus(STATUS status) {
        this.status = status;
    }

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    @Override
    public String toString() {
        return "StreamStatusDTO{" +
                "streamId='" + streamId + '\'' +
                ", taskId='" + taskId + '\'' +
                ", status=" + status +
                '}';
    }
}
