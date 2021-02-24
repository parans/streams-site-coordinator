package com.teradata.streams.sitecoordinator.models;

import java.util.List;

public interface StreamAllocationStrategy {
	List<String> getPartitions(String workerId);
}
