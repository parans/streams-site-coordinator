package com.teradata.streams.sitecoordinator.services.impl;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.dto.worker.SiteCoordinatorAction;
import com.teradata.streams.sitecoordinator.services.SiteCoordinatorSchedulerService;

@Service
public class DefaultSiteCoordinatorScheduler implements SiteCoordinatorSchedulerService {
	
	ExecutorService coreScheduler;
	
	public DefaultSiteCoordinatorScheduler() {
		coreScheduler = Executors.newSingleThreadExecutor();
	}
	
	@Override
	public void submit(String streamId, SiteCoordinatorAction sca) {
	}

	@Override
	public void submitTask(Runnable task) {
		coreScheduler.submit(task);
	}
}
