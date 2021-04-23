package com.teradata.streams.sitecoordinator.models;

import java.util.LinkedList;
import java.util.List;

public class DefaultStreamAllocationStrategy implements StreamAllocationStrategy {

    int numberOfPartitions;
    List<String> workerIds;
    int limit;

    public DefaultStreamAllocationStrategy(int partitionSize) {
        this.numberOfPartitions = partitionSize;
    }

    public void setWorkerIds(List<String> workerIds) {
        if (workerIds == null || workerIds.isEmpty()) {
            throw new IllegalArgumentException("worker ids cannot be null");
        }
        this.workerIds = workerIds;
        this.limit = this.numberOfPartitions / this.workerIds.size();
    }

    @Override
    public List<String> getPartitions(String workerId) {
        if (workerIds == null || this.workerIds.isEmpty()) {
            throw new IllegalStateException("worker ids not set");
        }
        List<String> partitions = new LinkedList<>();
        int idx = workerIds.indexOf(workerId);
        for (int i = idx * limit; i < (idx * limit) + limit; i++) {
            partitions.add(Integer.toString(i));
        }
        return partitions;
    }
}
