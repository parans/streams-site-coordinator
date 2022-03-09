package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO.Status;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.text.MessageFormat;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
public class WorkerManagerImpl implements WorkerManager {
    private static final Logger logger = LoggerFactory.getLogger(WorkerManagerImpl.class);
    @Value("${site-coordinator.stream.worker.action.pollIntervalMs:1000}")
    private long defaultPollInterval;
    // streamId -> Map<workerId,Worker>
    private Map<String, Map<String, Worker>> workersByWorkerIdMapByStreamIdMap;

    @Value("${site-coordinator.stream.worker.workerActiveCheckIntervalSeconds:30}")
    private int workerActiveCheckIntervalSeconds;

    @Value("${site-coordinator.stream.worker.workerReconfigureWaitTimeSeconds:30}")
    private int workerReconfigureWaitTimeSeconds;

    @Autowired
    @Lazy
    SiteManager siteManager;

    @Autowired
    private DatabaseIngestScheduler databaseIngestScheduler;

    @Autowired
    private ScheduledExecutorService scheduledExecutorService;

    @Autowired
    private StreamManager streamManager;

    public WorkerManagerImpl(
                             DatabaseIngestScheduler databaseIngestScheduler,
                             ScheduledExecutorService scheduledExecutorService) {
        this.databaseIngestScheduler = databaseIngestScheduler;
        this.scheduledExecutorService = scheduledExecutorService;
    }

    @PostConstruct
    private void init() {
        this.workersByWorkerIdMapByStreamIdMap = new ConcurrentHashMap<>();
        // Register health check scheduled task
        this.scheduledExecutorService.scheduleAtFixedRate(
                this::checkWorkerHealth,
                workerActiveCheckIntervalSeconds,
                workerActiveCheckIntervalSeconds,
                TimeUnit.SECONDS);
    }

    @Override
    public void reportStatus(TaskRequestDTO taskRequestDTO) throws InvalidStreamStateException, InvalidConfigException {
        String workerId = taskRequestDTO.getIngestWorkerId();
        logger.trace("reportStatus() Begin, workerId: {}", workerId);

        if(taskRequestDTO.getConsumeTaskStatus() != null){
            this.reportConsumeStatus(workerId, taskRequestDTO.getConsumeTaskStatus());
        }
    }

    //  TODO: this method must be in SiteManagerImpl
    /**
     * Validates that the Stream exists and is not STOPPED
     * @param streamId of the stream
     * @return Valid Stream
     * @throws InvalidConfigException when stream not configured
     * @throws InvalidStreamStateException when stream is in STOPPED state
     *
     */
    private Stream getStreamIfStreamIsValid(String streamId) throws InvalidConfigException,InvalidStreamStateException{
        if(siteManager.getStream(streamId) == null){
            logger.warn("getStreamIfStreamIsValid() - Invalid Stream Id, streamId: {}", streamId);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, ""));
        }
        // Implicitly checks stream existence
        Stream stream = siteManager.getStream(streamId);
        if(stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED){
            logger.warn("getStreamIfStreamIsValid() - Invalid Stream state, streamId: {}, state: {}, reason: {}",
                    streamId,
                    siteManager.getStream(streamId).getStreamStatus().getCurrentState().get(),
                    siteManager.getStream(streamId).getStreamStatus().getReason());
            throw new InvalidStreamStateException("Invalid stream state, the stream is already in STOPPED state.");
        }
        return stream;
    }

    private Worker getWorkerIfWorkerIsValid(Stream stream, String workerId) throws InvalidStreamStateException {
        String streamId = stream.getId();
        // Get Map of all workers assigned to the Stream
        if (!workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("getWorkerIfWorkerValid() - Stream does not have workers assigned streamId: {}, workerId: {}", streamId, workerId);
            throw new InvalidStreamStateException("stream does not have workers assigned to it");
        }
        Map<String, Worker> ingestWorkerByWorkerIdMap = workersByWorkerIdMapByStreamIdMap.get(streamId);
        //Get Worker
        if(!ingestWorkerByWorkerIdMap.containsKey(workerId)){
            logger.warn("getWorkerIfWorkerValid() - Worker Id is not valid for this stream streamId: {}, workerId: {}", streamId, workerId);
            throw new InvalidStreamStateException("workerId is not valid for the stream");
        }
        Worker worker = ingestWorkerByWorkerIdMap.get(workerId);
        // Check if the Worker is not in a STOPPING state
        if(worker.getWorkerStatus().getState() == WorkerStatus.STATE.STOPPING){
            logger.warn("submitAction() - worker is in a STOPPING state, no more actions possible. streamId: {}, workerId: {}", streamId, workerId);
            throw new InvalidStreamStateException("worker is in invalid state");
        }
        return  worker;
    }

    private boolean isWorkerReadyForIngest(Stream stream, ConsumeTaskStatusDTO consumeTaskStatusDTO) {
        return (stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.ACTIVE
                || stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.DATA_TRANSFER_ACTIVE)
                && (consumeTaskStatusDTO.getIngestReadyCount() > 0
                || consumeTaskStatusDTO.getErrorCount() > 0);
    }

    private int ingestReadyCount(Stream stream) {
        return workersByWorkerIdMapByStreamIdMap.get(stream.getId()).values()
                .stream().mapToInt(v -> v.getRecordsCount()).sum();
    }

    private int ingestReadyErrorCount(Stream stream) {
        return workersByWorkerIdMapByStreamIdMap.get(stream.getId()).values()
                .stream().mapToInt(v -> v.getErrorRecordCount()).sum();
    }


    @Override
    public void reportConsumeStatus(String workerId,ConsumeTaskStatusDTO consumeTaskStatusDTO) throws InvalidStreamStateException, InvalidConfigException {
        logger.trace("reportConsumeStatus() - begin, workerId: {}", workerId);
        
        StreamRuntimeError error =  StreamRuntimeError.NO_ERROR;
        String errorMessage = "";
        String streamId = consumeTaskStatusDTO.getStreamId();
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        Worker worker = getWorkerIfWorkerIsValid(stream,workerId);
        worker.updateRecordCount(consumeTaskStatusDTO.getIngestReadyCount());
        worker.updateErrorRecordsCount(consumeTaskStatusDTO.getErrorCount());
        

        if(Status.ERROR == consumeTaskStatusDTO.getConsumeStatus()) {
            error = StreamRuntimeError.CONSUME_ERROR;
            errorMessage = consumeTaskStatusDTO.getConsumeError();
        }
       
        // Report Consume status to Stream Manager
        streamManager.updateConsumeStatus(streamId, workerId, ingestReadyCount(stream),ingestReadyErrorCount(stream), error, errorMessage);

        // signal ingest data ready to scheduler
        if (isWorkerReadyForIngest(stream, consumeTaskStatusDTO)) {
            try {
                databaseIngestScheduler.signalReady(streamId);
            } catch(InvalidStateException exp) {
                logger.info("Could not signal task as ready, task maybe bloked or terminated", exp);
            }
        }
    }

    @Override
    public boolean submitAction(IngestWorkerAction ingestWorkerAction)
            throws InvalidStreamStateException, InvalidConfigException {
        String streamId = ingestWorkerAction.getStreamId();
        String workerId = ingestWorkerAction.getWorkerId();
        logger.debug("Submit IngestWorkerAction action, streamId: {}, workerId: {}", streamId, workerId);
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        Worker worker = getWorkerIfWorkerIsValid(stream,workerId);
        // Add task to Worker TaskQueue
        return worker.offerToDo(ingestWorkerAction);
    }

    @Override
    public IngestWorkerAction fetchActions(String streamId, String workerId) throws InvalidStreamStateException, InvalidConfigException {
        logger.trace("Fetching IngestWorkerActions");
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        Worker worker = getWorkerIfWorkerIsValid(stream,workerId);
        // Add task to Worker TaskQueue
        IngestWorkerAction action = null;
        try {
            action = worker.getTodoQueue().poll(defaultPollInterval, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            logger.error("Fetching IngestWorkerActions - interrupted exception, streamId: {} workerId: {}", streamId, workerId);
            Thread.currentThread().interrupt();
        }
        return action;
    }

    @Override
    public List<Worker> getActiveWorkers(String streamId) throws InvalidConfigException, InvalidStreamStateException {
        if (!this.workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers not registered with Work Manager for stream streamId: {}", streamId);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, ""));
        }
        // Get Validated Stream
        getStreamIfStreamIsValid(streamId);

        return workersByWorkerIdMapByStreamIdMap
                .get(streamId)
                .values()
                .stream()
                .filter(worker -> worker.getWorkerStatus().getState() == WorkerStatus.STATE.ONLINE)
                .collect(Collectors.toList());
    }

    @Override
    public void unregisterIngestWorkers(String streamId) {
        logger.debug("unregisterIngestWorkers() begin - streamId: {}", streamId);

        // Get Map of all workers assigned to the Stream
        if (!workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("unregisterIngestWorkers() - Stream does not have workers assigned  " +
                    "streamId: {}", streamId);

            return;
        }

        workersByWorkerIdMapByStreamIdMap.remove(streamId);
        logger.debug("unregisterIngestWorkers() completed - streamId: {}", streamId);
    }

    @Override
    public void registerIngestWorkers(String streamId) throws InvalidStreamStateException, InvalidConfigException {
        logger.debug("registerIngestWorkers() begin - streamId: {}", streamId);
        //Get stream - implicitly checks stream exists
        Stream stream = siteManager.getStream(streamId);

        // Check if workers already assigned
        if (workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers already registered for the stream streamId: {}", streamId);
            throw new InvalidStreamStateException("Can not re-register a stream allocation plan for a stream");
        }
        Map<String, Worker> ingestWorkerByWorkerIdMap = new HashMap<>();

        StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
        streamAllocationPlan.workers.forEach(workerId -> ingestWorkerByWorkerIdMap.put(workerId, new WorkerResource(workerId)));
        workersByWorkerIdMapByStreamIdMap.put(streamId,ingestWorkerByWorkerIdMap);
        logger.debug("registerIngestWorkers() added workers - streamId: {}, worker list: {}", streamId, streamAllocationPlan.workers);
    }

    public Worker getUnboundedWorker(String streamId) throws InvalidConfigException {
        if (!this.workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers not registered with Work Manager for stream streamId: {}", streamId);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, ""));
        }

        Optional<Worker> result = workersByWorkerIdMapByStreamIdMap
                .get(streamId)
                .values()
                .stream()
                .filter(worker -> worker.getWorkerStatus().getState() == WorkerStatus.STATE.NEW ||
                        worker.getWorkerStatus().getState() == WorkerStatus.STATE.OFFLINE)
                .findAny();
        return result.isPresent() ? result.get() : null;
    }

    public Worker bindToWorker(String streamId, String workerSystemId) throws InvalidConfigException {
        Worker worker = getUnboundedWorker(streamId);
        if(worker == null) {
            logger.warn("bindToWorker() - No unbounded workers at this time, cannot bind to a worker, streamId: {}, workerSystemId : {}",
                streamId, workerSystemId);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, ""));
        }

        try {
            worker.bind(workerSystemId);
        } catch (IllegalStateException exp) {
            logger.warn("bindToWorker - exception in worker bind, {}", exp.getLocalizedMessage());
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, ""));
        }
        logger.debug("bindToWorker(), worker bind success, streamId: {},workerId: {} -> {}", streamId, workerSystemId, worker.getId());
        return worker;
    }

    @Override
    public IngestWorkerAction fetchConfig(String streamId, String workerSystemId) throws InvalidConfigException {
        logger.debug("fetchConfig() Begin - streamId: {},workerSystemId: {}", streamId, workerSystemId);
        Stream stream = siteManager.getStream(streamId);

        // let stream-manager know that a new worker came online (and unblock anyone waiting for this event, if any)
        streamManager.onNewWorker(streamId, workerSystemId);

        Worker worker = bindToWorker(streamId, workerSystemId);
        IngestWorkerConsumeAction ingestWorkerConsumeAction = IngestWorkerConsumeAction.from(stream, worker.getId());
        return ingestWorkerConsumeAction;
    }

    public void checkWorkerHealth() {
        // Loop through all the workers and if a worker has a last update older than 1 minute then mark it offline
        long inactiveIfNotUpdatedSince = System.currentTimeMillis() -
                Duration.ofSeconds(workerActiveCheckIntervalSeconds).toMillis();
        // TODO - What should we do when a worker remains inactive for extended duration of time
        // JIRA - https://jira.td.teradata.com/jira/browse/STREAMING-603
        workersByWorkerIdMapByStreamIdMap
                .forEach((streamId, value) -> {
                    logger.debug("Checking worker health for streamId: {}", streamId);
                    for (Map.Entry<String, Worker> workerEntry : value.entrySet()) {
                        String workerId = workerEntry.getKey();
                        logger.trace("Checking worker health for streamId: {}, workerId: {}", streamId, workerId);
                        // if worker did not ping Site coordinator with in workerActiveCheckIntervalMinutes
                        if (workerEntry.getValue().getWorkerStatus().getState() == WorkerStatus.STATE.ONLINE
                        && workerEntry.getValue().getWorkerStatus().markOfflineIfNotUpdatedSince(inactiveIfNotUpdatedSince)) {
                            String workerSystemId = workerEntry.getValue().getWorkerSystemId();
                            streamManager.destroyIngestWorkerInstance(streamId,workerSystemId);
                            logger.warn("Worker marked inactive  streamId: {}, workerId: {}", streamId, workerId);
                        }
                    }
                });
    }

    /**
     * 1. Queue an IngestWorkerConsumeAction
     * 2. Wait for 30 seconds for worker to pick up the action
     * 3. If all workers have picked up the action, then reset is successful
     */
    public void reconfigureWorkers(Stream stream) throws InvalidStreamStateException, InvalidConfigException {
        if(stream.getStreamStatus().getCurrentState().get() != StreamStatus.STATE.RESET) {
            throw new InvalidStreamStateException("Stream state invalid, streamId:"
                    + stream.getId() + ", expected: RESET" + ", current:" + stream.getStreamStatus().getCurrentState().get());
        }
        List<Worker> activeWorkers = getActiveWorkers(stream.getId());
        boolean workSubmittedToAllWorkers = activeWorkers.stream().allMatch(worker -> {
            try {
                submitAction(IngestWorkerConsumeAction.from(stream, worker.getId()));
                return true;
            } catch (InvalidStreamStateException | InvalidConfigException e) {
                logger.warn("Failed to submit new consume task to worker, workerId: {}, streamId: {}", worker.getId(), stream.getId(), e);
            }
            return false;
        });
        if (!workSubmittedToAllWorkers) {
            logger.warn("Ingest work could not be submitted to all active workers. Aborting");
            throw new InvalidStreamStateException("Stream reset not successful for stream:" + stream.getId());
        }

        boolean workPickedByAllWorkers = false;
        // Wait for a maximum of 30 seconds to let the workers pick the action
        long timeNow = System.currentTimeMillis();
        while (System.currentTimeMillis() - timeNow < Duration.ofSeconds(workerReconfigureWaitTimeSeconds).toMillis()) {
            // Check if workers have picked up the action
            workPickedByAllWorkers = activeWorkers.stream().allMatch(worker -> {
                if (worker.getTodoQueue().isEmpty()) {
                    logger.info("resetWorkers() - Worker picked up action " +
                            "streamId: {}, workerId: {}", stream.getId(), worker.getId());
                    return true;
                }
                return false;
            });
            if (workPickedByAllWorkers) {
                logger.info("resetWorkers() - All workers picked the work");
                break;
            }
            // Wait a few seconds
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if(!workPickedByAllWorkers) {
            throw new InvalidStreamStateException("Stream reset not successful for stream:" + stream.getId());
        }
        logger.debug("resetWorkers() completed - streamId: {}",stream.getId());
    }

    // this method will expand the number of available placeholders for workers to allow them to "sign-in"
    @Override
    public void overProvisionWorkers(String streamId, int additionalWorkers) throws InvalidConfigException {
        logger.debug("overProvisionWorkers(): stream: {}, adding {} workers", streamId, additionalWorkers);
        if (additionalWorkers <= 0) {
            return;
        }

        Map<String, Worker> ingestWorkerByWorkerIdMap = workersByWorkerIdMapByStreamIdMap.get(streamId);
        if (ingestWorkerByWorkerIdMap == null) {
            logger.debug("overProvisionWorkers(): stream {} is not provisioned yet", streamId);
            return;
        }

        int index = ingestWorkerByWorkerIdMap.size();
        for (int i = 0; i < additionalWorkers; i++) {
            // find unique/nonexisting name
            while (ingestWorkerByWorkerIdMap.containsKey("worker"+index)) {
                // skip the names that already exist
                index++;
            }

            String workerId = "worker"+index;
            ingestWorkerByWorkerIdMap.put(workerId, new WorkerResource(workerId));
            logger.debug("overProvisionWorkers(): stream {}, added new worker {}", streamId, workerId);
        }
    }
}
