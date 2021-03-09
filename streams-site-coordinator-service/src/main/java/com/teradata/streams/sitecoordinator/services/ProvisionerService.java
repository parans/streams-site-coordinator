package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamModel;

public interface ProvisionerService {
	StreamAllocationPlan provision(Stream stream);
}
