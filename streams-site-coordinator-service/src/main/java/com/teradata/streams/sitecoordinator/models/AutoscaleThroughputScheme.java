package com.teradata.streams.sitecoordinator.models;

public class AutoscaleThroughputScheme implements ThroughputScheme {
    private int workerCount;

    public AutoscaleThroughputScheme(int workerCount) {
        if (workerCount < 1) {
            throw new IllegalArgumentException("Invalid workerCount");
        }
        this.workerCount = workerCount;
    }

    @Override
    public int numberOfWorkers(int partitionCount) {
        return this.workerCount;
    }
}
