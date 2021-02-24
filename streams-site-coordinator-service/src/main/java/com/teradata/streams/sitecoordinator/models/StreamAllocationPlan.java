package com.teradata.streams.sitecoordinator.models;

import java.util.List;

public class StreamAllocationPlan {
	public String streamId;
	public int partitonSize;
	public List<String> workers;
	public StreamAllocationStrategy strategy;
	
	public StreamAllocationPlan(String streamId, int partitionSize, List<String> workers, StreamAllocationStrategy strategy) {
		this.streamId = streamId;
		this.partitonSize = partitionSize;
		this.workers = workers;
		this.strategy = strategy;
	}
	
	public List<String> allocatePartitions(String workerId) {
		return strategy.getPartitions(workerId);
	}
}
