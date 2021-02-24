package com.teradata.streams.sitecoordinator.models;

import java.util.LinkedList;
import java.util.List;

public class DefaultStreamAllocationStrategy implements StreamAllocationStrategy {

	int numberOfPartitions;
	List<String> workerIds;
	int limit;
	
	public DefaultStreamAllocationStrategy(int partitionSize, List<String> workerIds) {
		this.numberOfPartitions = partitionSize;
		this.workerIds = workerIds;
		this.limit = partitionSize / workerIds.size();
	}
	
	@Override
	public List<String> getPartitions(String workerId) {
		List<String> partitions = new LinkedList<>();
		int idx = workerIds.indexOf(workerId);
		for(int i=idx*limit;  i < (idx*limit) + limit; i++) {
			partitions.add(Integer.toString(i));
		}
		return partitions;
	}

}
