package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO.Status;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.MetricService;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


@Service
public class WorkerManagerImpl implements WorkerManager {
    private static final Logger logger = LoggerFactory.getLogger(WorkerManagerImpl.class);
    public static final long DEFAULT_POLL_INTERVAL = 10L;
    // streamId -> Map<workerId,Worker>
    private Map<String, Map<String, Worker>> workersByWorkerIdMapByStreamIdMap;

    @Value("${site-coordinator.stream.worker.workerActiveCheckIntervalSeconds:30}")
    private int workerActiveCheckIntervalSeconds;

    @Autowired
    @Lazy
    SiteManager siteManager;

    @Autowired
    private DatabaseIngestScheduler databaseIngestScheduler;

    @Autowired
    private ScheduledExecutorService scheduledExecutorService;

    @Autowired
    private StreamManager streamManager;

    @Autowired
    private MetricService metricService;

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
        logger.debug("reportStatus() Begin, workerId: {}",workerId);

        if(taskRequestDTO.getConsumeTaskStatus() != null){
            this.reportConsumeStatus(workerId,taskRequestDTO.getConsumeTaskStatus());
        }
    }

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
            logger.warn("getStreamIfStreamIsValid() - Invalid Stream Id, streamId: {}",streamId);
            throw new InvalidConfigException("Invalid stream Id");
        }
        // Implicitly checks stream existence
        Stream stream = siteManager.getStream(streamId);
        if(stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED){
            logger.warn("getStreamIfStreamIsValid() - Invalid Stream state, streamId: {},state: {}, reason: {}",
                    streamId,
                    siteManager.getStream(streamId).getStreamStatus().getCurrentState().get(),
                    siteManager.getStream(streamId).getStreamStatus().getReason());
            throw new InvalidStreamStateException("Invalid stream Id");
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

    @Override
    public void reportConsumeStatus(String workerId,ConsumeTaskStatusDTO consumeTaskStatusDTO) throws InvalidStreamStateException, InvalidConfigException {
        logger.info("reportConsumeStatus() begin ,workerId: {}",workerId);
        String streamId = consumeTaskStatusDTO.getStreamId();
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        getWorkerIfWorkerIsValid(stream,workerId);
        logger.debug("reportConsumeStatus() new consumeStatus ,workerId: {},consumeTaskStatusDTO: {}", workerId,
                consumeTaskStatusDTO);
        // signal ingest data ready to scheduler
        if ( consumeTaskStatusDTO.getConsumeStatus() != Status.ERROR && 
                (consumeTaskStatusDTO.getIngestReadyCount() > 0 || 
                consumeTaskStatusDTO.getErrorCount() > 0)) {
            databaseIngestScheduler.signalReady(streamId);
        }

        // Report Consume status to Stream Manager
        streamManager.updateConsumeStatus(streamId,consumeTaskStatusDTO.getIngestReadyCount(), consumeTaskStatusDTO.getErrorCount(),
                Status.ERROR == consumeTaskStatusDTO.getConsumeStatus()? StreamRuntimeError.CONSUME_ERROR :
                        StreamRuntimeError.NO_ERROR);
        logger.debug("reportConsumeStatus() - signalReady(), streamId:{}", streamId);

        // Post Consume metric to coordinator manager
        MetricEventDto metricEventDto = metricService.generateErrorMetricEventDto(consumeTaskStatusDTO, workerId);
        metricService.postMetric(metricEventDto);
    }

    @Override
    public boolean submitAction(IngestWorkerAction ingestWorkerAction)
            throws InvalidStreamStateException, InvalidConfigException {
        logger.debug("Submit IngestWorkerAction action");
        String streamId = ingestWorkerAction.getStreamId();
        String workerId = ingestWorkerAction.getWorkerId();
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        Worker worker = getWorkerIfWorkerIsValid(stream,workerId);
        // Add task to Worker TaskQueue
        return worker.offerToDo(ingestWorkerAction);
    }

    @Override
    public IngestWorkerAction fetchActions(String streamId, String workerId) throws InvalidStreamStateException, InvalidConfigException {
        logger.info("Fetching IngestWorkerActions streamId: {}, workerId: {}", streamId, workerId);
        // Get Validated Stream
        Stream stream = getStreamIfStreamIsValid(streamId);
        // Get Validated Worker
        Worker worker = getWorkerIfWorkerIsValid(stream,workerId);
        // Add task to Worker TaskQueue
        IngestWorkerAction action = null;
        try {
            action = worker.getTodoQueue().poll(DEFAULT_POLL_INTERVAL, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            logger.info("Fetching IngestWorkerActions - no new actions available. streamId: {}, workerId: {}", streamId, workerId);
            Thread.currentThread().interrupt();
        }
        return action;
    }

    @Override
    public List<Worker> getActiveWorkers(String streamId) throws InvalidConfigException, InvalidStreamStateException {
        if (!this.workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers not registered with Work Manager for stream streamId: {}", streamId);
            throw new InvalidConfigException("Stream not configured");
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
    public void unregisterIngestWorkers(String streamId) throws InvalidStreamStateException, InvalidConfigException {
        logger.debug("inValidateIngestWorkers() begin - streamId: {}",streamId);
        // Get Validated Stream
        getStreamIfStreamIsValid(streamId);

        // Get Map of all workers assigned to the Stream
        if (!workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("inValidateIngestWorkers() - Stream does not have workers assigned  " +
                    "streamId: {}", streamId);
            throw new InvalidStreamStateException("stream does not have workers assigned to it");
        }

        List<String> allWorkerIdList = new ArrayList<>(workersByWorkerIdMapByStreamIdMap
                .get(streamId).keySet());
        // Send a stop action to all the workers
        allWorkerIdList.forEach(workerId ->{
            try {
                submitAction(new IngestWorkerStopAction(streamId,workerId));
            } catch (InvalidStreamStateException|InvalidConfigException e) {
                logger.warn("inValidateIngestWorkers() - Could not submit stop action " +
                        "streamId: {}, workerId: {}", streamId,workerId,e);
            }
        });
        // Wait for a maximum of 1 minute to let the workers pick the stop task
        // Workers will be force terminated by container runtime anyways
        long timeNow = System.currentTimeMillis();
        while(System.currentTimeMillis() -timeNow < Duration.ofMinutes(1).toMillis()){
            Iterator<Map.Entry<String, Worker>> iterator = workersByWorkerIdMapByStreamIdMap
                    .get(streamId)
                    .entrySet()
                    .iterator();
            // Remove workers in NON active state and those that are ACTIVE but picked up the stop action
            iterator.forEachRemaining(workerIdAndIngestWorker->{
                if(workerIdAndIngestWorker.getValue().getWorkerStatus().getState()!= WorkerStatus.STATE.ONLINE
                        || workerIdAndIngestWorker.getValue().getTodoQueue().isEmpty()){
                    iterator.remove();
                    logger.info("inValidateIngestWorkers() - Worker Invalidated " +
                            "streamId: {}, workerId: {}", streamId,workerIdAndIngestWorker.getKey());                }
            });
            if (workersByWorkerIdMapByStreamIdMap
                    .get(streamId).size() ==0){
                workersByWorkerIdMapByStreamIdMap.remove(streamId);
                logger.info("inValidateIngestWorkers() - All workers invalidated");
                break;
            }
            // Wait a few seconds
            try {
                Thread.sleep(1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        logger.debug("inValidateIngestWorkers() completed - streamId: {}",streamId);
    }

    @Override
    public void registerIngestWorkers(String streamId) throws InvalidStreamStateException ,InvalidConfigException{
        logger.debug("registerIngestWorkers() begin - streamId: {}",streamId);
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
        logger.debug("registerIngestWorkers() added workers - streamId: {}, worker list: {}",streamId,streamAllocationPlan.workers);
    }

    public Worker getUnboundedWorker(String streamId) throws InvalidConfigException {
        if (!this.workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers not registered with Work Manager for stream streamId: {}", streamId);
            throw new InvalidConfigException("Stream not configured");
        }

        Optional<Worker> result = workersByWorkerIdMapByStreamIdMap
                .get(streamId)
                .values()
                .stream()
                .findFirst()
                .filter(worker -> worker.getWorkerStatus().getState() == WorkerStatus.STATE.NEW ||
                        worker.getWorkerStatus().getState() == WorkerStatus.STATE.OFFLINE);
        return result.isPresent() ? result.get() : null;
    }

    public Worker bindToWorker(String streamId, String workerSystemId) throws InvalidConfigException {
        Worker worker = getUnboundedWorker(streamId);
        if(worker == null) {
            logger.warn("bindToWorker() - No unbounded workers at this time, streamId: {}, workerSystemId : {} ", streamId, workerSystemId);
            throw new InvalidConfigException("No unbounded workers at this time, cannot bind to a worker");
        }
        try {
            worker.bind(workerSystemId);
        } catch (IllegalStateException exp) {
            logger.warn("bindToWorker - exception in worker bind, {}", exp.getLocalizedMessage());
            throw new InvalidConfigException("exception in worker bind", exp);
        }
        logger.debug("bindToWorker(), worker bind sucess, streamId: {},workerId: {} -> {}",streamId, workerSystemId, worker.getId());
        return worker;
    }

    @Override
    public IngestWorkerAction fetchConfig(String streamId, String workerSystemId) throws InvalidConfigException {
        logger.debug("fetchConfig() Begin - streamId: {},workerSystemId: {}",streamId,workerSystemId);
        Stream stream = siteManager.getStream(streamId);
        StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
        Worker worker = bindToWorker(streamId, workerSystemId);
        final List<String> partitionIds = streamAllocationPlan.allocatePartitions(worker.getId());
        IngestWorkerConsumeAction ingestWorkerConsumeAction = IngestWorkerConsumeAction.from(stream, worker.getId());
        StreamSourceConfig streamSourceConfig = stream.getSourceConfig();
        streamSourceConfig.setPartitons(partitionIds);
        ingestWorkerConsumeAction.setStreamSourceConfig(streamSourceConfig);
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
                        logger.debug("Checking worker health for streamId: {}, workerId: {}", streamId, workerId);
                        // if worker did not ping Site coordinator with in workerActiveCheckIntervalMinutes
                        if (workerEntry.getValue().getWorkerStatus().getState().equals(WorkerStatus.STATE.ONLINE)
                        && workerEntry.getValue().getWorkerStatus().markOfflineIfNotUpdatedSince(inactiveIfNotUpdatedSince)) {
                            String workerSystemId = workerEntry.getValue().getWorkerSystemId();
                            streamManager.destroyIngestWorkerInstance(streamId,workerSystemId);
                            logger.warn("Worker marked inactive  streamId: {}, workerId: {}", streamId, workerId);
                        }
                    }
                });
    }

}
