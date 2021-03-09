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
    private IngestTransferTaskDTO ingestTransferTaskDTO;
    public static IngestWorkerTransferAction from(QGTransferRequestDTO qgTransferRequestDTO){
        IngestWorkerTransferAction ingestWorkerTransferAction = new IngestWorkerTransferAction();
        ingestWorkerTransferAction.ingestTransferTaskDTO = new IngestTransferTaskDTO();
        ingestWorkerTransferAction.ingestTransferTaskDTO.setTaskId(qgTransferRequestDTO.getQueryId());
        ingestWorkerTransferAction.ingestTransferTaskDTO.setQueryId(qgTransferRequestDTO.getQueryId());
        ingestWorkerTransferAction.ingestTransferTaskDTO.setInitiatorColumns(qgTransferRequestDTO.getInitiatorColumns());
        ingestWorkerTransferAction.ingestTransferTaskDTO.setConfigInfo(qgTransferRequestDTO.getConfigInfo());
        ingestWorkerTransferAction.ingestTransferTaskDTO.setQueryGridConfiguration(qgTransferRequestDTO.getQueryGridConfiguration());
        return ingestWorkerTransferAction;
    }
}
