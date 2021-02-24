package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.models.StreamModel;

public interface QueryGridManagerCoordinatorService {
	
	void offer(StreamModel streamModel);
}
