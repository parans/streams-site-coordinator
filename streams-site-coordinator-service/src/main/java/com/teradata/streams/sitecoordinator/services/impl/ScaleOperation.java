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
    private static final int pauseMs = 5*1000;

    private String streamId;
    private Stream stream;
    private long   timeInitiated;
    private int    originalWorkersCount;
    private int    targetWorkersCount;
    private int    partitionsCount;
    private List<String> partitions;
    private Map<String, String> workersMap;
    private List<String> workers;

    private CountDownLatch threadSyncSignal;   // thread synchronization
    private static final ProvisionerService provisionerService = new AutoscaleProvisionerService();

    private Map<String, Integer> registeredWorkers; // newly created worker's systemIds

    private SiteManager siteManager;
    private WorkerManager workerManager;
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
        logger.debug("ScaleOperation: awaiting new workers, stream: {}; going from {} to {} workers", streamId, originalWorkersCount, targetWorkersCount);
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
        int target = targetWorkersCount;
        if (isScalingOut()) {
            target = targetWorkersCount - originalWorkersCount;
        }
        synchronized (this) {
            registeredWorkers.put(workerSystemId, 1);
            int total = registeredWorkers.size();

            logger.debug("onNewWorkerCheckingIn(), streamId: {}; workerId: {}; checked-in: {}; expecting: {}", streamId, workerSystemId, total, target);
            if (total == target) {
                // we got all the workers we were waiting for -> unblock the "scaling" thread
                threadSyncSignal.countDown();
            }
        }
    }

    void scaleSequence() throws WorkerTimedWaitException, WorkerOrchestratorException, StreamIdempotencyException, InvalidStreamStateException, InvalidConfigException {
        logger.trace("scaleSequence(): start (streamId: {}, original workers {}; target workers {}; partitions {})", streamId, originalWorkersCount, targetWorkersCount, partitionsCount);
        changeWorkers();
        logger.trace("scaleSequence(): pre-configure (streamId: {})", streamId);
        reconfigure();
        logger.trace("scaleSequence(): post-configure (streamId: {})", streamId);
        discardUnneededWorkers();
        logger.trace("scaleSequence(): completed (streamId: {})", streamId);
    }

    void setNewAllocationPlan() throws InvalidConfigException {
        // set the number of workers
        ThroughputScheme scheme = new AutoscaleThroughputScheme(targetWorkersCount);
        stream.getThroughputConfig().setScheme(scheme);

        // create new allocation plan
        StreamAllocationPlan plan = provisionerService.provision(stream, partitions, workers);
        stream.setStreamAllocationPlan(plan);
    }

    void reconfigure() throws InvalidConfigException, InvalidStreamStateException {
        if (isScalingOut()) {
            setNewAllocationPlan();
            diagnose("after setStreamAllocationPlan");

            // send new allocation configs to all registered workers (based on new allocation plan)
            siteManager.reconfigureStream(stream);
            diagnose("after reconfigureStream");
        }
    }

    void changeWorkers() throws WorkerTimedWaitException, WorkerOrchestratorException, StreamIdempotencyException, InvalidConfigException, InvalidStreamStateException {
        if (isScalingOut()) {
            int additionalWorkers = targetWorkersCount - originalWorkersCount;
            logger.trace("changeWorkers(++): initiate launch of additional workers, streamId {}, workers {}", streamId, additionalWorkers);
            workers = siteManager.provisionWorkers(streamId, additionalWorkers);
            diagnose("after provisionWorkers");

            logger.trace("changeWorkers(++): initiate launch of additional workers, streamId {}", streamId);
            this.workerOrchestratorService.updateWorkers(stream, targetWorkersCount);

            logger.trace("changeWorkers(++): waiting for all new workers to check in, streamId {}", streamId);
            waitForAllNewWorkersToCheckIn();
            logger.trace("changeWorkers(++): completed, streamId {}", streamId);
        } else {
            logger.debug("changeWorkers(--): initiate scale in, streamId: {}, target workers: {}", streamId, targetWorkersCount);

            // 1. change stream's state to 'reset'
            if (!stream.getStreamStatus().getCurrentState().compareAndSet(StreamStatus.STATE.ACTIVE, StreamStatus.STATE.RESET)) {
                logger.error("changeWorkers(--): Invalid stream state, streamId: {}, current state:{}, expected state {}", stream.getId(), stream.getStreamStatus().getCurrentState(), StreamStatus.STATE.RESET);
                throw new InvalidStreamStateException("Stream state is invalid, expected state RESET but was " + stream.getStreamStatus().getCurrentState());
            }

            // 2. block ingestion
            logger.debug("changeWorkers(--): blocking ingestion, streamId: {}", streamId);
            siteManager.blockIngestion(streamId);

            // 3. scale to zero
            logger.debug("changeWorkers(--): scaling to zero, streamId: {}", streamId);
            this.workerOrchestratorService.updateWorkers(stream, 0);

            workerManager.diagnose("before killAllWorkers");

            logger.debug("changeWorkers(--): kill.all.workers, streamId: {}", streamId);
            killAllWorkers(stream);

            try {
                Thread.sleep(pauseMs);     // just to allow spin down of old workers
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            workerManager.diagnose("after killAllWorkers");

            // change allocation plan
            logger.debug("changeWorkers(--): setNewAllocationPlan, streamId: {}", streamId);
            setNewAllocationPlan();

            // change map of workers (prune) => desired # of entries
            logger.debug("changeWorkers(--): provisionWorkers, streamId: {}", streamId);
            siteManager.provisionWorkers(streamId, -targetWorkersCount);

            workerManager.diagnose("after provisionWorkers");

            // unblock ingestion
            logger.debug("changeWorkers(--): unblocking ingestion, streamId: {}", streamId);
            siteManager.unblockIngestion(streamId);

            // change to active
            logger.debug("changeWorkers(--): changing stream's status to ACTIVE, streamId: {}", streamId);
            if (!stream.getStreamStatus().getCurrentState().compareAndSet(StreamStatus.STATE.RESET, StreamStatus.STATE.ACTIVE)) {
                logger.error("changeWorkers(--): Invalid stream state, streamId: {}, current state:{}, expected state {}", stream.getId(), stream.getStreamStatus().getCurrentState(), StreamStatus.STATE.RESET);
                throw new InvalidStreamStateException("Stream state is invalid, expected state RESET but was " + stream.getStreamStatus().getCurrentState());
            }

            workerManager.diagnose("after stream switch to active");

            // scale to N
            logger.debug("changeWorkers(--): scaling to {}, streamId: {}", targetWorkersCount, streamId);
            this.workerOrchestratorService.updateWorkers(stream, targetWorkersCount);

            // 5. wait for all (brand new) workers to come
            logger.debug("changeWorkers(--): waitForAllNewWorkersToCheckIn, streamId: {}", streamId);
            waitForAllNewWorkersToCheckIn();

            workerManager.diagnose("after waitForAllNewWorkersToCheckIn");
        }
    }

    private void killAllWorkers(Stream stream) throws InvalidStreamStateException, InvalidConfigException {
        logger.debug("killAllWorkers(): streamId: {}", streamId);
        List<Worker> list = workerManager.getAllWorkers(stream);
        for (Worker worker : list) {
            logger.debug("killAllWorkers(): streamId: {}, worker.sys.id: {}; state: {}",
                    streamId, worker.getWorkerSystemId(), worker.getWorkerStatus().getState().name());
            if (worker.getWorkerSystemId() != null) {
                try {
                    workerOrchestratorService.destroyWorkerInstance(stream.getId(), worker.getWorkerSystemId());
                } catch (Exception e) {
                    logger.error("killAllWorkers(): failed to destroyWorkerInstance. streamId: {}, worker.sys.id: {}", streamId, worker.getWorkerSystemId(), e);
                }
            }
        }
    }

    void discardUnneededWorkers() {
        if (!isScalingOut()) {
            logger.debug("discardUnneededWorkers(): completed, streamId {}", streamId);
            // TODO: need a good way to identify and discard excessive workers (e.g. workerOrchestratorService.destroyWorkerInstance(streamId, systemId))
        }
    }

    private void diagnose(String when) {
        if (workerManager != null) {
            workerManager.diagnose(when);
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

        public ScaleOperation.ScaleOperationBuilder workerManager(WorkerManager value) {
            inner.workerManager = value;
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
