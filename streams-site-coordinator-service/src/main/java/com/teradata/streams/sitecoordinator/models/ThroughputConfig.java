package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.AppConfig;
import com.teradata.streams.sitecoordinator.dto.stream.ThroughputConfigDTO;

class DefaultThroughputScheme implements ThroughputScheme {
    int maxPartitonsPerWorker;
    static int workerLimit;

    public DefaultThroughputScheme() {
        maxPartitonsPerWorker = Integer.parseInt(AppConfig
                .properties()
                .getProperty("site-coordinator.stream.worker.maxPartitions", "3"));;
        workerLimit = Integer.parseInt(AppConfig
                .properties()
                .getProperty("site-coordinator.stream.worker.limit", "10"));
    }

    @Override
    public int numberOfWorkers(int partitionCount) {
        //This equation will provide the ceiling; ceiling is taken when partitionCount
        // is less than partitions per worker
        int workerCount = (partitionCount + maxPartitonsPerWorker - 1)/maxPartitonsPerWorker;
        return Math.min(workerLimit, workerCount);
    }
}

class ManualThroughputScheme implements ThroughputScheme {
    static int workerLimit;
    Integer maxWorkers;
    int maxPartitionsPerWorker;

    ManualThroughputScheme(Integer maxWorkers, int maxPartitionsPerWorker) {
        if(maxWorkers != null && maxWorkers.intValue() < 0) {
            throw new IllegalArgumentException("Invalid maxWorker count");
        }
        if(maxPartitionsPerWorker < 0) {
            throw new IllegalArgumentException("Invalid maxPartitionsPerworker count");
        }
        this.maxWorkers = maxWorkers;
        this.maxPartitionsPerWorker = maxPartitionsPerWorker;
        workerLimit = Integer.parseInt(AppConfig
                .properties()
                .getProperty("site-coordinator.stream.worker.limit", "6"));
    }

    @Override
    public int numberOfWorkers(int partitionCount) {
        int workerCount = (partitionCount + maxPartitionsPerWorker - 1)/maxPartitionsPerWorker;
        if(maxWorkers != null) {
            return Math.min(workerLimit, Math.min(maxWorkers.intValue(), workerCount));
        }
        return Math.min(workerLimit, workerCount);
    }
}

public class ThroughputConfig {
    private ThroughputScheme scheme;
    private ThroughputConfigDTO throughputConfigDTO;

    public static ThroughputConfig from(ThroughputConfigDTO throughputConfigDTO) {
        ThroughputConfig throughputConfig = new ThroughputConfig();
        throughputConfig.throughputConfigDTO = throughputConfigDTO;
        if(throughputConfigDTO != null) {
            if(throughputConfigDTO.getScheme().equals(ThroughputConfigDTO.ThroughputScheme.MANUAL)) {
                int maxPartitionsPerWorker = throughputConfigDTO.getManualConfig().getMaxPartitionsPerWorker();
                Integer maxWorkers = throughputConfigDTO.getManualConfig().getMaxWorkers();
                throughputConfig.scheme = new ManualThroughputScheme(maxWorkers, maxPartitionsPerWorker);
                return throughputConfig;
            }
        }
        throughputConfig.scheme = new DefaultThroughputScheme();
        return throughputConfig;
    }

    public ThroughputScheme getScheme() {
        return scheme;
    }

    public void setScheme(ThroughputScheme scheme) {
        this.scheme = scheme;
    }

    public ThroughputConfigDTO getThroughputConfigDTO() {
        return throughputConfigDTO;
    }

    public void setThroughputConfigDTO(ThroughputConfigDTO throughputConfigDTO) {
        this.throughputConfigDTO = throughputConfigDTO;
    }
}
