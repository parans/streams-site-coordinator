package com.teradata.streams.sitecoordinator.services;

import java.util.List;

import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;

public interface IngestWorkerCoordinatorService {
	
	void reportStatus(TaskRequestDTO taskRequest);
	
	void submitAction(IngestWorkerAction ingestWorkerAction);
	
	List<IngestWorkerAction> fetchActions(final String streamId, final String workerId);
}
