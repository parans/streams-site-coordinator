package com.teradata.streams.sitecoordinator.models;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonSubTypes.Type;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskDTO;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "action")
@JsonSubTypes({ @Type(value = IngestWorkerConsumeAction.class, name = "consume"),
	@Type(value = IngestWorkerTransferAction.class, name = "transfer"),
	@Type(value = IngestWorkerTransferErrorAction.class, name = "transferError") })
public abstract class IngestWorkerAction {
    private String streamId;
    private String workerId;

    public abstract String getAction();

    public String getStreamId() {
	return streamId;
    }

    public void setStreamId(String streamId) {
	this.streamId = streamId;
    }

    public String getWorkerId() {
	return workerId;
    }

    public void setWorkerId(String workerId) {
	this.workerId = workerId;
    }
    
    public static IngestWorkerAction from(QGTransferRequestDTO qgTransferRequestDTO, String workerId, int maxBatches) {
        IngestWorkerAction action = null;
        String streamId = qgTransferRequestDTO.getStreamId();

        IngestTransferTaskDTO ingestTransferTaskDTO = new IngestTransferTaskDTO();
        ingestTransferTaskDTO.setTaskId(qgTransferRequestDTO.getQueryId());
        ingestTransferTaskDTO.setQueryId(qgTransferRequestDTO.getQueryId());
        ingestTransferTaskDTO.setInitiatorColumns(qgTransferRequestDTO.getInitiatorColumns());
        ingestTransferTaskDTO.setConfigInfo(qgTransferRequestDTO.getConfigInfo());
        ingestTransferTaskDTO.setQueryGridConfiguration(qgTransferRequestDTO.getQueryGridConfiguration());
        ingestTransferTaskDTO.setMaxRecordBatches(maxBatches);

        if (qgTransferRequestDTO.isErrorRecords()) {
            // This is an error stream, return IngestWorkerTransferErrorAction instance
            IngestWorkerTransferErrorAction ingestWorkerTransferErrorAction = new IngestWorkerTransferErrorAction();

            ingestWorkerTransferErrorAction.setStreamId(streamId);
            ingestWorkerTransferErrorAction.setWorkerId(workerId);
            ingestWorkerTransferErrorAction.ingestTransferTaskDTO = ingestTransferTaskDTO;
            action = ingestWorkerTransferErrorAction;
        } else {
            IngestWorkerTransferAction ingestWorkerTransferAction = new IngestWorkerTransferAction();

            ingestWorkerTransferAction.setStreamId(streamId);
            ingestWorkerTransferAction.setWorkerId(workerId);
            ingestWorkerTransferAction.ingestTransferTaskDTO = ingestTransferTaskDTO;
            action = ingestWorkerTransferAction;
        }
        return action;
    }
}
