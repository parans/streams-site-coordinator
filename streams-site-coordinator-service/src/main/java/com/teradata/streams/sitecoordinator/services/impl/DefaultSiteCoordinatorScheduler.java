package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.worker.SiteCoordinatorAction;
import com.teradata.streams.sitecoordinator.services.SiteCoordinatorSchedulerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.concurrent.Callable;
import java.util.concurrent.ScheduledExecutorService;

@Service
public class DefaultSiteCoordinatorScheduler implements SiteCoordinatorSchedulerService {

	/**
	 * Singleton single threaded Executor used for running short lived Site Coordinator tasks
	 * used across Site Coordinator Services
	 * -Initialized in AppConfig.java
	 */
	@Autowired
	private ScheduledExecutorService coreScheduler;
	
	@Override
	public void submit(String streamId, SiteCoordinatorAction sca) {
		// TODO
	}

	@Override
	public void submitTask(Runnable task) {
		coreScheduler.submit(task);
	}

	@Override
	public void submitTask(Callable task) {
		coreScheduler.submit(task);
	}
}
