package com.teradata.streams.sitecoordinator.models;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedList;
import java.util.List;

/**
 * Implementation of StreamAllocationStrategy that uses given number of workers to evenly distribute
 * available partitions across the workers.
 */
public class WorkerCountBasedStreamAllocationStrategy implements StreamAllocationStrategy {
    private static Logger logger = LoggerFactory.getLogger(WorkerCountBasedStreamAllocationStrategy.class);
    private List<String> workerIds;
    private List<String> partitionList;

    public WorkerCountBasedStreamAllocationStrategy(List<String> partitionList) {
        this.partitionList = partitionList;
    }

    public void setWorkerIds(List<String> workerIds) {
        if (workerIds == null || workerIds.isEmpty()) {
            throw new IllegalArgumentException("worker ids cannot be null");
        }
        this.workerIds = workerIds;

        int partitions = this.partitionList.size();
        int workers = this.workerIds.size();

        if (workers > partitions) {
            throw new IllegalArgumentException("too many workers ("+workers+") for the given number of partitions ("+partitions+")");
        }
    }

    /**
     *  This method returns a list of partitions assigned to a worker with the given "id".
     *  the assignment is determined by evenly distributing "remaining" partitions across
     *  "remaining" workers.
     * @param workerId - ID of the worker
     * @return
     */
    @Override
    public List<String> getPartitions(String workerId) {
        if (workerIds == null || this.workerIds.isEmpty()) {
            throw new IllegalStateException("worker ids not set");
        }
        List<String> result = new LinkedList<>();
        int idx = workerIds.indexOf(workerId);

        if (idx < 0 || idx >= this.workerIds.size()) {
            // this is to allow return af an empty list for "unknown" workers
            logger.debug("getPartitions(). countbased. workerId: {}, index: {}, partitions: {} (out-of-band worker)", workerId, idx, result);

            for (String id : workerIds) {
                logger.debug("getPartitions(). known worker.id: {}", id);
            }
            return result;
        }

        int remainingPartitions = this.partitionList.size();
        int skip = 0;
        for (int w = 0; w < this.workerIds.size(); w++) {
            int remainingWorkers = this.workerIds.size() - w;
            int partitionsInThisWorker = remainingPartitions / remainingWorkers;

            if (w == idx) {
                for (int i = skip; i < (skip+partitionsInThisWorker); i ++) {
                    result.add(partitionList.get(i));
                }
                logger.debug("getPartitions(). countbased. workerId: {}, index: {}, partitions: {}, (total # of workers: {})",
                        workerId, idx, result, String.valueOf(this.workerIds.size()));
                return result;
            }

            remainingPartitions -= partitionsInThisWorker;
            skip += partitionsInThisWorker;
        }
        logger.debug("getPartitions(): failed to get partitions list for given worker {}", workerId);
        return result;
    }
}
