package com.teradata.streams.sitecoordinator.models;

import java.util.List;

/**
 * Contains the plan to divide the stream among workers
 * @author sp186129
 *
 */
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
