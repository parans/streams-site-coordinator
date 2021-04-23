package com.teradata.streams.sitecoordinator.models;

import java.util.List;

/**
 * Contains the plan to divide the stream among workers
 * @author sp186129
 */
public class StreamAllocationPlan {
    private String streamId;
    private int partitonSize;
    private int workerCount;
    public List<String> workers;
    private StreamAllocationStrategy strategy;

    public StreamAllocationPlan(String streamId, int partitionSize, int workerCount,
            StreamAllocationStrategy strategy) {
        this.streamId = streamId;
        this.partitonSize = partitionSize;
        this.strategy = strategy;
        this.workerCount = workerCount;
    }

    public void setWorkerIds(List<String> workers) {
        if (workers.size() != workerCount) {
            throw new IllegalArgumentException("list size must be equal to worker count:");
        }
        this.workers = workers;
        this.strategy.setWorkerIds(workers);
    }

    public int numberOfWorkers() {
        return workerCount;
    }

    public List<String> allocatePartitions(String workerId) {
        return strategy.getPartitions(workerId);
    }

    public String getStreamId() {
        return streamId;
    }

    public int getParitionSize() {
        return partitonSize;
    }
}
