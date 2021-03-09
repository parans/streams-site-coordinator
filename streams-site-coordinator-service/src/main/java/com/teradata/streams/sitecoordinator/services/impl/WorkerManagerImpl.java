package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskResponseDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;


@Service
public class WorkerManagerImpl implements WorkerManager {

    private final static Logger logger = LoggerFactory.getLogger(WorkerManagerImpl.class);
    public static long DEFAULT_POLL_INTERVAL = 10L;
    // Check worker health every 2 minutes
    public static final  Duration WORKER_HEALTH_CHECK_INTERVAL = Duration.ofMinutes(2);
    public static int MAX_COUNT = 5;

    // streamId -> Map<workerId,Worker>
    private Map<String, Map<String, Worker>> workersByWorkerIdMapByStreamIdMap;

    @Autowired
    SiteManager siteManager;

    @Autowired
    QGDataExportManager qgDataExportManager;

    @PostConstruct
    private void init() {
        workersByWorkerIdMapByStreamIdMap = new ConcurrentHashMap<>();
    }

    @Override
    public void reportStatus(TaskRequestDTO taskRequestDTO) throws InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException, IngestExecutionException {
        String workerId = taskRequestDTO.getIngestWorkerId();
        logger.info("reportStatus() Begin, workerId: {}",workerId);

        if(taskRequestDTO.getConsumeTaskStatus() != null){
            this.reportConsumeStatus(workerId,taskRequestDTO.getConsumeTaskStatus());
        }
        if(taskRequestDTO.getIngestWorkerId() != null){
            qgDataExportManager.accumulateTransferResult(workerId,taskRequestDTO.getIngestTransferTaskStatus());
        }


    }

    private void checkIfStreamStateValid(String streamId) throws InvalidConfigException,InvalidStreamStateException{
        if(siteManager.getStream(streamId) == null){
            logger.info("Invalid Stream Id, streamId: {}",streamId);
            throw new InvalidConfigException("Invalid stream Id");
        }
        if(siteManager.getStream(streamId).getStreamStatus().getCurrentState() == StreamStatus.STATE.STOPPED){
            logger.info("Invalid Stream state, streamId: {},state: {}, reason: {}",
                    streamId,
                    siteManager.getStream(streamId).getStreamStatus().getCurrentState(),
                    siteManager.getStream(streamId).getStreamStatus().getReason());
            throw new InvalidStreamStateException("Invalid stream Id");
        }

    }
    @Override
    public void reportConsumeStatus(String workerId,ConsumeTaskStatusDTO consumeTaskStatusDTO) throws InvalidStreamStateException, InvalidConfigException {
        logger.info("reportConsumeStatus() begin ,workerId: {}",workerId);
        String streamId = consumeTaskStatusDTO.getStreamId();
        // Validate Stream State
        checkIfStreamStateValid(streamId);

        Stream stream = siteManager.getStream(streamId);
        logger.debug("reportConsumeStatus() new consumeStatus ,workerId: {},consumeTaskStatusDTO: {}",workerId,consumeTaskStatusDTO);
        // Increment availability count
        stream.getStreamStatus().increaseAvailableRecordCount(consumeTaskStatusDTO.getConsumeCount());

    }

    @Override
    public boolean submitAction(IngestWorkerAction ingestWorkerAction) throws InvalidStreamStateException, InvalidConfigException {
        logger.info("Submit IngestWorkerAction action");
        String streamId = ingestWorkerAction.streamId;
        String workerId = ingestWorkerAction.workerId;
        // Validate Stream State
        checkIfStreamStateValid(streamId);

        // Get Map of all workers assigned to the Stream
        if (!workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("submitAction() - Unable to validate worker. Possibly stream allocation plan not yet registered, " +
                    "workerId: {}, streamId: {}", workerId, streamId);
            throw new InvalidStreamStateException("Unable to validate workerId");
        }
        Map<String, Worker> streamWorkersByWorkerIdMap = workersByWorkerIdMapByStreamIdMap.get(streamId);
        Worker worker = streamWorkersByWorkerIdMap.getOrDefault(workerId, new WorkerResource(workerId));
        // Add task to Worker TaskQueue
        return worker.offerToDo(ingestWorkerAction);
    }

    @Override
    public List<IngestWorkerAction> fetchActions(String streamId, String workerId) throws InvalidStreamStateException, InvalidConfigException {
        logger.info("Fetching IngestWorkerActions streamId: {}, workerId: {}", streamId, workerId);
        // Validate Stream State
        checkIfStreamStateValid(streamId);
        // Get Map of all workers assigned to the Stream
        if (!workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Unable to validate worker. Possibly stream allocation plan not yet registered, " +
                    "workerId: {}, streamId: {}", workerId, streamId);
            throw new InvalidStreamStateException("Unable to validate workerId");
        }
        Map<String, Worker> streamWorkersByWorkerIdMap = workersByWorkerIdMapByStreamIdMap.get(streamId);
        Worker worker = streamWorkersByWorkerIdMap.getOrDefault(workerId, new WorkerResource(workerId));
        List<IngestWorkerAction> res = new LinkedList<>();
        for (int i = 0; i < MAX_COUNT; i++) {
            IngestWorkerAction action;
            try {
                action = worker.getTodoQueue().poll(DEFAULT_POLL_INTERVAL, TimeUnit.MILLISECONDS);
                if (action == null){
                    // No more action
                    break;
                }
                res.add(action);
            } catch (InterruptedException e) {
                logger.info("Fetching IngestWorkerActions - no new actions available. streamId: {}, workerId: {}", streamId, workerId);
                break;
            }
        }
        return res;
    }

    @Override
    public List<Worker> getActiveWorkers(String streamId) throws InvalidConfigException, InvalidStreamStateException {
        if (!this.workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers not registerd with Work Manager for stream streamId: {}", streamId);
            throw new InvalidConfigException("Stream not configured");
        }
        // Validate Stream State
        checkIfStreamStateValid(streamId);
        return workersByWorkerIdMapByStreamIdMap
                .get(streamId)
                .values()
                .stream()
                .filter(worker -> worker.getWorkerStatus().getState() == WorkerStatus.STATE.ONLINE)
                .collect(Collectors.toList());
    }

    @Override
    public void registerIngestWorkers(String streamId) throws InvalidStreamStateException ,InvalidConfigException{
        if (workersByWorkerIdMapByStreamIdMap.containsKey(streamId)) {
            logger.warn("Workers already registered for the stream streamId: {}", streamId);
            throw new InvalidStreamStateException("Can not re-register a stream allocation plan for a stream");
        }
        Stream stream = siteManager.getStream(streamId);
        // Get Map of all workers assigned to the Stream
        Map<String, Worker> streamWorkersByWorkerIdMap = new HashMap<>();
        StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
        streamAllocationPlan.workers.forEach(workerId -> streamWorkersByWorkerIdMap.put(workerId, new WorkerResource(workerId)));
        workersByWorkerIdMapByStreamIdMap.put(streamId,streamWorkersByWorkerIdMap);
        logger.debug("Added Ingest Workers for Stream - streamId: {}, workers: {}",streamId,streamWorkersByWorkerIdMap);
        //Create consume action for each worker
        submitConsumeTaskToEachWorkerInStream(streamId);

    }

    private void submitConsumeTaskToEachWorkerInStream(String streamId) throws InvalidConfigException {
        logger.info("submitConsumeTaskToEachWorkerInStream() Begin - streamId: {}",streamId);
        Stream stream = siteManager.getStream(streamId);
        StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();
        List<String> workerIds = streamAllocationPlan.workers;
        boolean workSubmittedToAllWorkers = workerIds.stream().allMatch(workerId -> {
            try {
                submitNewConsumeAction(streamId,workerId);
                return true;
            } catch ( InvalidStreamStateException | InvalidConfigException e) {
                logger.warn("registerStream() - Failed to submit new consume task to worker, workerId: {}, streamId: {}", workerId, streamId, e);
            }
            return false;
        });
        logger.info("After workSubmittedToAllWorkers {}",workSubmittedToAllWorkers);
        if (!workSubmittedToAllWorkers) {
            logger.warn("registerStream() - Could not enqueue consume task for all workers(possible misconfiguration). streamId: {}", streamId);
            throw new InvalidConfigException("Could not enqueue consume task for all workers(possible misconfiguration)");
        }
    }

    private  void submitNewConsumeAction(String streamId,String workerId) throws InvalidConfigException, InvalidStreamStateException {
        logger.info("submitNewConsumeAction() Begin - streamId: {},workerId: {}",streamId,workerId);
        Stream stream = siteManager.getStream(streamId);
        StreamAllocationPlan streamAllocationPlan = stream.getStreamAllocationPlan();

        final List<String> partitionIds = streamAllocationPlan.allocatePartitions(workerId);
        IngestWorkerConsumeAction ingestWorkerConsumeAction = IngestWorkerConsumeAction.from(stream, workerId);
        StreamSourceConfig streamSourceConfig = stream.getSourceConfig();
        streamSourceConfig.setPartitionIds(partitionIds);
        ingestWorkerConsumeAction.setStreamSourceConfig(streamSourceConfig);
        this.submitAction(ingestWorkerConsumeAction);
        logger.info("submitNewConsumeAction() OK - streamId: {},workerId: {}",streamId,workerId);
    }

    // Every 5 minutes
    @Scheduled(fixedDelay = 5*60*1000, initialDelay = 5*60*1000)
    private void checkWorkerHealth() {
    // Loop through all the workers and if a worker has a last update older than 1 minute then mark it offline
        long inActiveIfUpdatedBefore = System.currentTimeMillis() - WORKER_HEALTH_CHECK_INTERVAL.toMillis();
        workersByWorkerIdMapByStreamIdMap
                .entrySet()
                .forEach(streamEntry -> {
                    String streamId = streamEntry.getKey();
                    logger.info("Checking worker health for streamId: {}", streamId);
                    streamEntry.getValue().entrySet()
                            .forEach(workerEntry ->{
                                String workerId = workerEntry.getKey();
                                logger.info("Checking worker health for streamId: {}, workerId: {}", streamId,workerId);
                                if (workerEntry.getValue().getWorkerStatus().markOfflineIfNotUpdatedSince(inActiveIfUpdatedBefore)){
                                    logger.warn("Worker marked inactive  streamId: {}, workerId: {}", streamId,workerId);
                                    // Enqueue a consume action for when the worker retries to connect again
                                    try {
                                        submitNewConsumeAction(streamId,workerId);
                                    } catch (InvalidConfigException|InvalidStreamStateException e) {
                                        logger.warn("Failed to set REVIVE task for INACTIVE worker for streamId: {}, workerId: {}", streamId,workerId,e);
                                    }
                                }
                            });
                });
    }

}
