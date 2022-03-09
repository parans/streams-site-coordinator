package com.teradata.streams.sitecoordinator.services.impl;

import java.text.MessageFormat;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.models.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;

/**
 * Implementation of ProvisionerService that utilizes WorkerCountBasedStreamAllocationStrategy
 * in its stream allocation plan (in other words, it determines distribution of partitions of the scream
 * based on the given number of workers)
 */
public class AutoscaleProvisionerService implements ProvisionerService {
    private static final Logger logger = LoggerFactory.getLogger(AutoscaleProvisionerService.class);

    @Override
    public StreamAllocationPlan provision(Stream stream, List<String> activePartitions) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.trace("provision() - streamId: {}", streamId);

        int partitionCount = activePartitions.size();
        int workerCount = stream.getThroughputConfig().getScheme().numberOfWorkers(partitionCount);

        if (workerCount < 1) {
            logger.error("Worker count is less than 1 for configuration - streamId: {}, partitions: {}", streamId, partitionCount);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, "(START)"));
        }

        logger.info("provision() - streamId: {}; partitions: {}; workers : {}", streamId, partitionCount, workerCount);

        List<String> workers = new LinkedList<>();
        IntStream.range(0, workerCount).forEach(idx -> workers.add("worker" + idx));

        StreamAllocationPlan sap = new StreamAllocationPlan(streamId, partitionCount, workerCount,
                new WorkerCountBasedStreamAllocationStrategy(activePartitions));
        sap.setWorkerIds(workers);
        return sap;
    }
}
