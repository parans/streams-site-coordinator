package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;

public interface WorkerOrchestratorService {
	void orchestrate(StreamAllocationPlan streamAllocationPlan);
}
