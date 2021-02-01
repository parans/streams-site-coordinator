package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;


@Schema(
        name = "TaskResponse",
        description = "The next set of tasks for the Ingest worker")
public class TaskResponseDTO {

    @Schema(description = "The next ingest task for the worker to work upon")
    private IngestTransferTaskDTO ingestTransferTask;

    @Schema(description = "The next Consume task for the worker to work upon.")
    private ConsumeTaskDTO consumeTaskStatus;

    public IngestTransferTaskDTO getIngestTransferTask() {
        return ingestTransferTask;
    }

    public void setIngestTransferTask(IngestTransferTaskDTO ingestTransferTask) {
        this.ingestTransferTask = ingestTransferTask;
    }

    public ConsumeTaskDTO getConsumeTaskStatus() {
        return consumeTaskStatus;
    }

    public void setConsumeTaskStatus(ConsumeTaskDTO consumeTaskStatus) {
        this.consumeTaskStatus = consumeTaskStatus;
    }
}
