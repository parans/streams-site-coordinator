package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.worker.SiteCoordinatorAction;

import java.util.concurrent.Callable;

public interface SiteCoordinatorSchedulerService {
	
	void submit(final String streamId, final SiteCoordinatorAction sca);
	
	void submitTask(Runnable task);

	void submitTask(Callable task);
}
