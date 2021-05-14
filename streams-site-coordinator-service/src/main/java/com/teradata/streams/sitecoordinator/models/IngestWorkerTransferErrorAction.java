package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskDTO;

public class IngestWorkerTransferErrorAction extends IngestWorkerAction {
    IngestTransferTaskDTO ingestTransferTaskDTO;

    public IngestTransferTaskDTO getIngestTransferTaskDTO() {
        return ingestTransferTaskDTO;
    }

    public void setIngestTransferTaskDTO(IngestTransferTaskDTO ingestTransferTaskDTO) {
        this.ingestTransferTaskDTO = ingestTransferTaskDTO;
    }

    @Override
    public String getAction() {
        return "transferError";
    }
}
