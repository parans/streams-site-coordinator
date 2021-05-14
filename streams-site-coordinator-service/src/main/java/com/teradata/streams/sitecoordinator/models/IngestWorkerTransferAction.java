package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskDTO;

/**
 * Actions instructing the ingestWorker to perform data transfer from
 * internal ByteBuffers to QueryGrid manager. The fields of TransferAction
 * are to be defined here. The fields include column metadata, handle to 
 * QG amanger and so on.
 * @author sp186129
 *
 */
public class IngestWorkerTransferAction extends IngestWorkerAction {
    IngestTransferTaskDTO ingestTransferTaskDTO;
    
    public IngestTransferTaskDTO getIngestTransferTaskDTO() {
		return ingestTransferTaskDTO;
	}

	public void setIngestTransferTaskDTO(IngestTransferTaskDTO ingestTransferTaskDTO) {
		this.ingestTransferTaskDTO = ingestTransferTaskDTO;
	}

	@Override
	public String getAction() {
		return "transfer";
	}
}
