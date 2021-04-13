package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.Stream;

public interface WorkerOrchestratorService {
	void orchestrate(Stream stream);

	void removeResources(Stream stream);
}
