package com.teradata.streams.sitecoordinator.services.impl;

import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.services.IngestWorkerCoordinatorService;

@Service
public class IngestWorkerCoordinatorServiceImpl implements IngestWorkerCoordinatorService {
	
	public static Logger logger = LoggerFactory.getLogger(IngestWorkerCoordinatorServiceImpl.class);
	public static long DEFAULT_POLL_INTERVAL = 10L;
	public static int MAX_COUNT = 5;
	
	private long pollInterval;
	private Map<String, Map<String, LinkedBlockingQueue<IngestWorkerAction>>> ingestWorkersActionsMap;
	
	public IngestWorkerCoordinatorServiceImpl() {
		ingestWorkersActionsMap = new ConcurrentHashMap<>();
		pollInterval = DEFAULT_POLL_INTERVAL;
	}

	@Override
	public void submitAction(IngestWorkerAction ingestWorkerAction) {
		logger.info("Submit IngestWorkerAction action");
		Map<String, LinkedBlockingQueue<IngestWorkerAction>> workerActions = ingestWorkersActionsMap.getOrDefault(ingestWorkerAction.streamId,
				new ConcurrentHashMap<String, LinkedBlockingQueue<IngestWorkerAction>>());
		
		LinkedBlockingQueue<IngestWorkerAction> actions = workerActions.getOrDefault(ingestWorkerAction.workerId, new LinkedBlockingQueue<>());
		
		actions.add(ingestWorkerAction);
		
		if(!workerActions.containsKey(ingestWorkerAction.workerId)) {
			workerActions.put(ingestWorkerAction.workerId, actions);
		}
		
		if(ingestWorkersActionsMap.containsKey(ingestWorkerAction.streamId)) {
			ingestWorkersActionsMap.put(ingestWorkerAction.streamId, workerActions);
		}
	}

	@Override
	public List<IngestWorkerAction> fetchActions(String streamId, String workerId) {
		logger.info("Fetching IngestWorkerActions");
		Map<String, LinkedBlockingQueue<IngestWorkerAction>> workerActions = ingestWorkersActionsMap.get(streamId);
		LinkedBlockingQueue<IngestWorkerAction> actions = workerActions.get(workerId);
		List<IngestWorkerAction> res = new LinkedList<>();
		for(int i=0; i<MAX_COUNT; i++) {
			IngestWorkerAction action;
			try {
				action = actions.poll(pollInterval, TimeUnit.MILLISECONDS);
				res.add(action);
			} catch (InterruptedException e) {
				logger.info("No actions, returning list");
				break;
			}
		}
		return res;
	}

	@Override
	public void reportStatus(TaskRequestDTO taskRequest) {
		// TODO Auto-generated method stub
	}

}
