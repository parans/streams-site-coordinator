package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

/**
 * Class that holds all necessary details during the process of reditributing workload across
 * different number of workers (Autoscaling component)
 */
class ScaleOperation {
    private static final Logger logger = LoggerFactory.getLogger(ScaleOperation.class);

    private String streamId;
    private Stream stream;
    private long   timeInitiated;
    private int    originalWorkersCount;
    private int    targetWorkersCount;
    private int    partitionsCount;
    private List<String> partitions;
    private Map<String, String> workersMap;

    private CountDownLatch threadSyncSignal;   // thread synchronization
    private static final ProvisionerService provisionerService = new AutoscaleProvisionerService();

    private Map<String, Integer> registeredWorkers; // newly created worker's systemIds

    private SiteManager siteManager;
    private WorkerOrchestratorService workerOrchestratorService;
    private StreamConfigChangeRequestDTO request;   // the request that originated this change

    ScaleOperation() {
        this.threadSyncSignal = new CountDownLatch( 1 );
        this.registeredWorkers = new HashMap<>();
    }

    boolean isScalingOut() {
        return originalWorkersCount < targetWorkersCount;
    }

    String getStreamId() {
        return streamId;
    }

    int getWorkersCount() {
        return targetWorkersCount;
    }

    void waitForAllNewWorkersToCheckIn() {
        if (!isScalingOut()) {
            return;
        }
        logger.debug("ScaleOperation: awaiting new workers, stream: {}", streamId);
        try {
            threadSyncSignal.await();
            logger.debug("ScaleOperation: all new workers are online, stream: {}", streamId);
        } catch (InterruptedException ie) {
            logger.error("Error in wait, stream: {}; error: {}", streamId, ie);
            Thread.currentThread().interrupt();
        }
    }

    public void onNewWorkerCheckingIn(String workerSystemId) {
        // this is called from another thread (when new workers come online)
        if (!isScalingOut()) {
            return;
        }
        int total = 0;
        synchronized (this) {
            registeredWorkers.put(workerSystemId, 1);
            total = registeredWorkers.size();

            if (total == (targetWorkersCount - originalWorkersCount)) {
                // we got all the workers we were waiting for -> unblock the "scaling" thread
                threadSyncSignal.countDown();
            }
        }
    }

    void scaleSequence() throws WorkerTimedWaitException, WorkerOrchestratorException, StreamIdempotencyException, InvalidStreamStateException, InvalidConfigException {
        logger.trace("scaleSequence(): start (streamId: {}, original workers {}; target workers {}; partitions {})", streamId, originalWorkersCount, targetWorkersCount, partitionsCount);
        createNewWorkers();
        logger.trace("scaleSequence(): pre-configure (streamId: {})", streamId);
        reconfigure();
        logger.trace("scaleSequence(): post-configure (streamId: {})", streamId);
        discardUnneededWorkers();
        logger.trace("scaleSequence(): completed (streamId: {})", streamId);
    }

    void reconfigure() throws InvalidConfigException, InvalidStreamStateException {

        // set the number of workers
        ThroughputScheme scheme = new AutoscaleThroughputScheme(targetWorkersCount);
        stream.getThroughputConfig().setScheme(scheme);

        // create new allocation plan
        StreamAllocationPlan plan = provisionerService.provision(stream, partitions);
        stream.setStreamAllocationPlan(plan);

        // send new allocation configs to all registered workers (based on new allocation plan)
        siteManager.reconfigureStream(stream);
    }

    void createNewWorkers() throws WorkerTimedWaitException, WorkerOrchestratorException, StreamIdempotencyException, InvalidConfigException {
        if (isScalingOut()) {
            int additionalWorkers = targetWorkersCount - originalWorkersCount;
            logger.trace("createNewWorkers(): initiate launch of additional workers, streamId {}, workers {}", streamId, additionalWorkers);
            siteManager.overProvisionWorkers(streamId, additionalWorkers);

            logger.trace("createNewWorkers(): initiate launch of additional workers, streamId {}", streamId);
            this.workerOrchestratorService.updateWorkers(stream, targetWorkersCount);

            logger.trace("createNewWorkers(): waiting for all new workers to check in, streamId {}", streamId);
            waitForAllNewWorkersToCheckIn();
            logger.trace("createNewWorkers(): completed, streamId {}", streamId);
        }
    }

    void discardUnneededWorkers() {
        if (!isScalingOut()) {
            logger.debug("discardUnneededWorkers(): completed, streamId {}", streamId);
            // TODO: need a good way to identify and discard excessive workers (e.g. workerOrchestratorService.destroyWorkerInstance(streamId, systemId))
        }
    }

    /**
     * Builder class for (outer) ScaleOperation class
     */
    public static class ScaleOperationBuilder {
        private ScaleOperation inner;

        public ScaleOperationBuilder() {
            this.inner = new ScaleOperation();
        }

        public ScaleOperation.ScaleOperationBuilder streamId(String sid) {
            inner.streamId = sid;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder stream(Stream stream) {
            inner.stream = stream;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder originalWorkersCount(int value) {
            inner.originalWorkersCount = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder targetWorkersCount(int value) {
            inner.targetWorkersCount = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder siteManager(SiteManager value) {
            inner.siteManager = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder workerOrchestratorService(WorkerOrchestratorService value) {
            inner.workerOrchestratorService = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder streamConfigChangeRequestDTO(StreamConfigChangeRequestDTO value) {
            inner.request = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder partitionsCount(int value) {
            inner.partitionsCount = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder partitions(List<String> value) {
            inner.partitions = value;
            return this;
        }

        public ScaleOperation.ScaleOperationBuilder workersMap(Map<String, String> value) {
            inner.workersMap = value;
            return this;
        }

        public ScaleOperation build() {
            inner.timeInitiated = System.currentTimeMillis();
            return inner;
        }
    }
}
