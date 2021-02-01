package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;

@Schema(
        name = "TaskRequest",
        description = "Polling request from Worker to Site Coordinator to fetch list of next tasks. The request contains the status of tasks that the worker was previously assigned.")
public class TaskRequestDTO {
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "UUID generated at ingest  worker startup")
    private String IngestWorkerId;

    @NotBlank
    @Schema(example = "ip-172-31-2-9.us-east-2.compute.internal",
            description = "The host the ingest worker is running on so Site Coordinator can make sure stream workers are balanced across instances")
    private String Host;

    @Schema(description = "Status of  previous consume task from worker")
    private ConsumeTaskStatusDTO consumeTaskStatus;

    @Schema(description = "Status of previous transfer task from worker")
    private IngestTransferTaskStatusDTO ingestTransferTaskStatus;

    public String getIngestWorkerId() {
        return IngestWorkerId;
    }

    public void setIngestWorkerId(String ingestWorkerId) {
        IngestWorkerId = ingestWorkerId;
    }

    public String getHost() {
        return Host;
    }

    public void setHost(String host) {
        Host = host;
    }

    public ConsumeTaskStatusDTO getConsumeTaskStatus() {
        return consumeTaskStatus;
    }

    public void setConsumeTaskStatus(ConsumeTaskStatusDTO consumeTaskStatus) {
        this.consumeTaskStatus = consumeTaskStatus;
    }

    public IngestTransferTaskStatusDTO getIngestTransferTaskStatus() {
        return ingestTransferTaskStatus;
    }

    public void setIngestTransferTaskStatus(IngestTransferTaskStatusDTO ingestTransferTaskStatus) {
        this.ingestTransferTaskStatus = ingestTransferTaskStatus;
    }
}
