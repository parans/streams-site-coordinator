package com.teradata.streams.sitecoordinator.services.impl;

import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

@Service
public class DefaultWorkerOrchestratorServiceImpl implements WorkerOrchestratorService {

	@Override
	public void orchestrate(Stream stream) {
		// TODO Auto-generated method stub
		/**
		 * At the end of orchestrate step update the status 
		 * of the task in the control plane to STARTED
		 */
	}

	@Override
	public void removeResources(Stream stream) {
		// TODO - remove the worker containers for this stream from ECS/AWS/GCP etc ...
	}

}
