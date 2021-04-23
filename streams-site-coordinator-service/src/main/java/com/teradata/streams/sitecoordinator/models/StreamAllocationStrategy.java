package com.teradata.streams.sitecoordinator.models;

import java.util.List;

public interface StreamAllocationStrategy {

    void setWorkerIds(List<String> workerIds);
    
    List<String> getPartitions(String workerId);
}
