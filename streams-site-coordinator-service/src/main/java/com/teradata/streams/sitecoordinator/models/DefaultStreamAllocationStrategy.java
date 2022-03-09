package com.teradata.streams.sitecoordinator.models;

import java.util.LinkedList;
import java.util.List;

public class DefaultStreamAllocationStrategy implements StreamAllocationStrategy {

    List<String> workerIds;
    List<String> partitionList;
    int limit;

    public DefaultStreamAllocationStrategy(List<String> partitionList) {
        this.partitionList = partitionList;
    }

    public void setWorkerIds(List<String> workerIds) {
        if (workerIds == null || workerIds.isEmpty()) {
            throw new IllegalArgumentException("worker ids cannot be null");
        }
        this.workerIds = workerIds;
        int workerSize = this.workerIds.size();
        this.limit = (this.partitionList.size() + workerSize - 1)/ workerSize;
    }

    @Override
    public List<String> getPartitions(String workerId) {
        if (workerIds == null || this.workerIds.isEmpty()) {
            throw new IllegalStateException("worker ids not set");
        }
        List<String> partitions = new LinkedList<>();
        int idx = workerIds.indexOf(workerId);
        if (idx >= 0) { // this check is to allow return af an empty list for "unknown" workers
            for (int i = idx * limit; i < partitionList.size() && i < (idx * limit) + limit; i++) {
                partitions.add(partitionList.get(i));
            }
        }
        return partitions;
    }
}
