package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;
import com.teradata.streams.sitecoordinator.services.autoscaler.Autoscaler;
import com.teradata.streams.sitecoordinator.services.autoscaler.EventStore;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.text.MessageFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

@Service
public class StreamManagerImpl implements StreamManager {
    private static final Logger logger = LoggerFactory.getLogger(StreamManagerImpl.class);
    private static final int MAXIMUM_WORKERS_PER_STREAM = 30;

    @Value("${site-coordinator.stream.connectionFailureThresholdCount:3}")
    private long connectionFailureThresholdCount;

    @Value("${site-coordinator.stream.failedStateWaitThresholdSeconds:120}")
    private long failedStateWaitThresholdSeconds;

    @Value("${site-coordinator.stream.ingest.interval.ms:500}")
    private long ingestInterval;

    @Value("${site-coordinator.stream.retryableIngestErrorThresholdCountThreshold:3}")
    private long retryableIngestFailureThresholdCountThreshold;

    @Value("${site-coordinator.stream.maxAutoscaleThreadPoolSize:5}")
    private int maxAutoscaleThreadPoolSize;

    @Autowired
    private StreamValidation streamValidationService;

    @Autowired
    private SiteCoordinatorSchedulerService siteCoordinatorScheduler;

    @Autowired
    private ProvisionerService provisionerService;

    @Autowired
    private WorkerOrchestratorService workerOrchestratorService;

    @Autowired
    private DatabaseIngestScheduler dataIngestScheduler;

    @Autowired
    private SiteManager siteManager;
    
    @Autowired
    private CoordinatorManagerService managementPlane;

    @Autowired
    private EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;
    
    @Autowired
    private MeterRegistry meterRegistry;
    
    @Autowired
    private StreamMonitor streamMonitor;

    @Autowired
    private RecordBatchTunerService recordBatchTunerService;

    private Map<String, ScaleOperation> scaleOperationByStreamIdMap;    // map of ongoing scale operations and streams
    private ExecutorService scaleOperationExecutor;

    @PostConstruct
    private void init() {
        this.scaleOperationByStreamIdMap = new ConcurrentHashMap<>();
        this.scaleOperationExecutor = Executors.newFixedThreadPool(maxAutoscaleThreadPoolSize);
    }

    private void handleWorkerTimedWaitException(Stream stream) {
        try {
            workerOrchestratorService.destroyWorkers(stream);
        } catch (WorkerOrchestratorException | WorkerTimedWaitException e) {
            logger.error("Could not destroyWorkers, streamId: {}, error: {}", stream.getId(), e);
        }
    }
    
    private void setAndReportError(Stream stream, String message) {
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
        stream.getStreamStatus().setReason(message);
        try {
            managementPlane.reportStreamStatus(stream);
        } catch (CoordinatorManagerException e) {
            logger.error("Error reporting to management plane, streamId: {}, error: {}", stream.getId(), e);
        }
    }
    /**
     *
     * @param stream Stream
     * @throws InvalidConfigException      when stream is not configured
     */
    void validateConfiguration(Stream stream) throws InvalidConfigException {
        streamValidationService.validateAccessToForeignServerTable(stream);
        logger.debug("validateConfiguration() Foreign Server Table access OK - streamId: {}", stream.getId());
        streamValidationService.validateEventStreamingSystemConfig(stream);
        logger.debug("validateConfiguration() Source Config OK - streamId: {}", stream.getId());
        streamValidationService.validateColumnConfig(stream);
        logger.debug("validateConfiguration() Translation Rules OK - streamId: {}", stream.getId());
        streamValidationService.validateErrorTableColumnConfig(stream);
        logger.debug("validateConfiguration() Error Config OK - streamId: {}", stream.getId());
    }

    @Override
    public void startStream(StartStreamRequestDTO startStreamRequestDTO) {
        final String streamId = startStreamRequestDTO.getStreamId();
        logger.info("startStream() Begin streamId: {}", streamId);

        Stream stream = new StreamResource(startStreamRequestDTO);
        this.siteManager.registerStream(stream);

        // Async - Start Stream
        Runnable startStreamTask = () -> {
            try {
                // Validate Stream Configuration
                logger.debug("startStream() Begin Validation streamId: {}", streamId);
                validateConfiguration(stream);
                logger.info("startStream() Validation OK - streamId: {}", streamId);
                startStreamSequence(stream);
            } catch (Exception e) {
                // Start Stream Task is async.Just log the error here.
                // We are not checking the status of startStreamTask as of now.
                // There is no use of rethrowing this error
                logger.error("startStream() - FAILED to start stream streamId: {}, error: {}",streamId, e);
                siteManager.invalidateStreamAndWorkers(streamId);
                setAndReportError(stream, e.getMessage());

            }
        };
        
        // Wrap the StartStream task with a Micrometer timer so that we can time it
        Timer startStreamTimer = meterRegistry.timer("start.stream.timer", "stream.id", streamId);
        startStreamTask = startStreamTimer.wrap(startStreamTask);
        
        siteCoordinatorScheduler.submitTask(startStreamTask);
    }

    void startStreamSequence(Stream stream) throws InvalidConfigException, WorkerOrchestratorException {
        String streamId = stream.getId();
        logger.info("startStreamSequence() begin - streamId: {}", streamId);
        try {
            // 1. Get Active partitions from Event streaming system
            EventStreamingSystemService eventStreamingSystemService =
                    eventStreamingSystemServiceFactory.get(stream.getSourceConfig().getSystemType());
            List<String> activePartitions = eventStreamingSystemService.getTopicPartitionList(stream.getSourceConfig());
            // 2. Update offsets
            eventStreamingSystemService.updateInitialOffsets(stream, activePartitions);
            // 3. Get stream allocation plan
            StreamAllocationPlan streamAllocationPlan = provisionerService.provision(stream, activePartitions);
            stream.setStreamAllocationPlan(streamAllocationPlan);
            // 4. Provision Workers for the Stream
            this.workerOrchestratorService.spawnWorkers(stream);
            // 5. Register ingest  workers
            this.siteManager.registerIngestWorkers(stream);
            // 6. Register ingest tasks
            dataIngestScheduler.submit(new DefaultIngestTask(stream, ingestInterval, this,
                    managementPlane, recordBatchTunerService));
            // 7. Mark Stream as STARTED
            stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
            // 8. report status of the stream to the control plane
            managementPlane.reportStreamStatus(stream);
            // 9. Let the StreamStatusMonitor know this stream is running
            streamMonitor.registerRunningStream(streamId);
            // 10. Publish stream state change
            EventStore.onStreamStart(streamId, activePartitions.size(), stream.getStreamAllocationPlan().numberOfWorkers());
            logger.info("startStreamSequence() completed - streamId: {}", streamId);
        } catch (IngestSchedulerException | CoordinatorManagerException | WorkerTimedWaitException e) {
            // When there is worker timed wait exception destroy worker
            logger.warn("startStream() - FAILED to start stream streamId: {}, error: {}", streamId, e);

            handleWorkerTimedWaitException(stream);

            siteManager.invalidateStreamAndWorkers(streamId);
            streamMonitor.removeStreamState(streamId);
            setAndReportError(stream, e.getMessage());

        } catch (StreamIdempotencyException e) {
            // Start Stream Task is async.Just log the error here.
            // Do not set the stream to error in case of idempotency error
            // There is no use of rethrowing this error
            logger.warn("startStream() - FAILED to start stream streamId: {}, error: {}", streamId, e);
        }
    }

    @Override
    public void stopStream(String streamId) throws InvalidConfigException {
        logger.info("stopStream() begin - streamId: {}", streamId);
        // Get validated stream
        final Stream stream = siteManager.getStream(streamId);

        // TODO: handle idempotent requests
        if(stream.getStreamStatus().getCurrentState().get() == StreamStatus.STATE.STOPPED) {
            logger.warn("stopStream() - stream is already in STOPPED state, streamId: {}", streamId);
            String errorMessage = MessageFormat.format(ErrorMessageTemplates.STREAM_STATE_ERROR, streamId,
                    StreamStatus.STATE.STOPPED);

            throw new InvalidConfigException(errorMessage);
        }

        // 1. Terminate the ingest task for this stream (scheduler will no longer schedule an ingest task for this stream)
        this.dataIngestScheduler.signalTerminate(streamId);
        
        // Async - Stop Stream
        Runnable stopStreamTask = () -> {
            try {
                stopStreamSequence(stream);
            } catch (Exception e) {
                // Stop Stream Task is async.  Just log the error here.
                // We are not checking the status of stopStreamTask as of now.
                // There is no use of rethrowing this error
                logger.error("stopStream() - FAILED to stop stream streamId: {}, error: {}", streamId, e);
                setAndReportError(stream, e.getMessage());
            }
        };

        // Wrap the StopStream task with a Micrometer timer so that we can time it
        Timer timer = meterRegistry.timer("stop.stream.timer", "stream.id", streamId);
        stopStreamTask = timer.wrap(stopStreamTask);
        
        siteCoordinatorScheduler.submitTask(stopStreamTask);
    }

    void stopStreamSequence(Stream stream) throws WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException {
        String streamId = stream.getId();
        logger.info("stopStreamAction() begin the stop stream sequence - streamId: {}", streamId);
        // 2. Invalidate Stream with Site Manager - this invalidates workers too
        this.siteManager.invalidateStreamAndWorkers(streamId);
        // 3. Deallocate Provisioned Containers for the Stream
        this.workerOrchestratorService.destroyWorkers(stream);
        // 4. Set Stream state to STOPPED
        if(stream.getStreamStatus().getCurrentState().get() != StreamStatus.STATE.ERROR) {
            stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);
        }
        //report status to control plane
        this.managementPlane.reportStreamStatus(stream);
        streamMonitor.removeStreamState(streamId);

        // Publish stream state change
        EventStore.onStreamStop(streamId);

        logger.info("stopStreamAction() completed - streamId: {}", streamId);
    }

    @Override
    public void updateConsumeStatus(String streamId, String workerId, int readyForIngestCount, int errorsReadyForIngestCount,
            StreamRuntimeError streamRuntimeError, String errorMessage) throws InvalidConfigException {
        logger.info("Capture worker consume status - readyForIngestCount: {}, streamRuntimeError: {}", readyForIngestCount, streamRuntimeError);
        Stream stream = siteManager.getStream(streamId);
        if (streamRuntimeError == null || streamRuntimeError == StreamRuntimeError.NO_ERROR) {
            Set<String> erredWorkers = stream.getConsumeErredWorkers();

            erredWorkers.remove(workerId);

            if (erredWorkers.size() == 0) {
                StreamStatus streamStatus = stream.getStreamStatus();
                streamStatus.updateReadyForIngestRecordsCount(readyForIngestCount);
                streamStatus.updateReadyForIngestErrorRecordsCount(errorsReadyForIngestCount);
                streamStatus.setLastConsumeUpdateTime(System.currentTimeMillis());
                clearStreamError(stream, StreamRuntimeError.CONSUME_ERROR);
            }
        } else {
            stream.addConsumeErredWorker(workerId);
            handleStreamError(stream, streamRuntimeError, errorMessage);
        }
    }

    @Override
    public void updateIngestStatus(String streamId, int ingestedCount, int ingestedErrorsCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException {
        logger.debug("updateIngestStatus() Begin - streamId: {}, ingestCount: {}, streamRuntimeError: {}", streamId, ingestedCount, streamRuntimeError);
        Stream stream = siteManager.getStream(streamId);
        StreamStatus streamStatus = stream.getStreamStatus();
        // Set the stream state to ACTIVE if it was DATA_TRANSFER_ACTIVE .Noting for other states
        streamStatus.getCurrentState().compareAndSet(StreamStatus.STATE.DATA_TRANSFER_ACTIVE, StreamStatus.STATE.ACTIVE);
        streamStatus.setLastIngestUpdateTime(System.currentTimeMillis());
        if (streamRuntimeError == null || streamRuntimeError == StreamRuntimeError.NO_ERROR) {
            streamStatus.getIngestRetryFailureCount().set(0);
            clearStreamError(stream,StreamRuntimeError.CONNECTION_ERROR);
            clearStreamError(stream,StreamRuntimeError.INGEST_ERROR);
            clearStreamError(stream, StreamRuntimeError.RETRYABLE_INGEST_ERROR);
        }
    }

    @Override
    public void destroyIngestWorkerInstance(String streamId, String workerSystemId) {
        logger.debug("destroyIngestWorkerInstance()  Begin - streamId: {} ,workerSystemId :{}", streamId, workerSystemId);
        workerOrchestratorService.destroyWorkerInstance(streamId,workerSystemId);
    }

    private void clearStreamError(Stream stream,StreamRuntimeError runtimeError){
        stream.getStreamStatus().clearRuntimeError(runtimeError);
    }

    /**
     * Run stream reconfigure asynchronously
     * @param stream
     */
    private void reconfigureStream(Stream stream) {
        Callable<Boolean> errorAction = () -> {
            boolean resetSuccessful = false;
            try {
                siteManager.reconfigureStream(stream);
                resetSuccessful = true;
            } catch (InvalidStreamStateException | InvalidConfigException e) {
                logger.error("Error in reset:{}, {}", stream.getId(), e);
                stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, stream.getId(), " (INGEST)"));
                stopStream(stream.getId());
            }
            return resetSuccessful;
        };
        siteCoordinatorScheduler.submitTask(errorAction);
    }

    @Override
    public void handleStreamError(Stream stream, StreamRuntimeError runtimeError, String errorMessage) {
        stream.getStreamStatus().getIngestRetryFailureCount().addAndGet(1);
        stream.getStreamStatus().incrementErrorCount(runtimeError);
        String streamId = stream.getId();
        Map<StreamRuntimeError, StreamErrorCount> errorCounts = stream.getStreamStatus().getErrorCounts();
        Callable<Boolean> errorAction = () -> {
            this.stopStream(stream.getId());
            return true;
        };

        switch(runtimeError) {
            case UNCHECKED_ERROR:
                // Stop stream on an unchecked runtime error
                logger.error("Encountered an unchecked runtime exception, streamId: {}", streamId);
                streamMonitor.updateStreamState(streamId, StreamRuntimeError.UNCHECKED_ERROR);
                stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, streamId, ""));
                stream.getStreamStatus().setErrorAction(errorAction);
                break;
            case OFFSET_COMMIT_ERROR:
                // Stop stream on an offset commit runtime error
                logger.error("Encountered an error in committing offsets, streamId: {}", streamId);
                streamMonitor.updateStreamState(streamId, StreamRuntimeError.UNCHECKED_ERROR);
                stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, streamId, " (OFFSET)"));
                stream.getStreamStatus().setErrorAction(errorAction);
                break;
            case CONNECTION_ERROR:
                if (errorCounts.get(StreamRuntimeError.CONNECTION_ERROR).getCount()>connectionFailureThresholdCount){
                    // Stop stream if the connection error count is more than a threshold
                    logger.error("Encountered more than {} Connection errors, streamId: {}",
                        connectionFailureThresholdCount, streamId);
                    streamMonitor.updateStreamState(streamId, StreamRuntimeError.CONNECTION_ERROR);
                    stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                    stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, streamId, " (CONNECTION)"));
                    stream.getStreamStatus().setErrorAction(errorAction);
                }
                break;
            case CONSUME_ERROR:
                if (System.currentTimeMillis() -
                    errorCounts.get(StreamRuntimeError.CONSUME_ERROR).getErrorStateBeginTimeMs() > failedStateWaitThresholdSeconds*1000){
                    // Stop stream if the consume error has not be cleared within a threshold period
                    // A consume failure can be cleared by a subsequent successful consume
                    logger.error("Encountered an consume error that has not been cleared since {} seconds, streamId: {}",
                        failedStateWaitThresholdSeconds, streamId);
                    streamMonitor.updateStreamState(streamId, StreamRuntimeError.CONSUME_ERROR);
                    stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                    stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, streamId, " (CONSUME)"));
                    stream.getStreamStatus().setErrorAction(errorAction);
                }
                break;
            case RETRYABLE_INGEST_ERROR:
                // workerId should be used for retryable errors
                if (errorCounts.get(StreamRuntimeError.RETRYABLE_INGEST_ERROR).getCount() >= retryableIngestFailureThresholdCountThreshold) {
                    // Stop stream if the ingest error has not be cleared within a threshold period
                    // A ingest failure can be cleared by a subsequent successful ingest
                    logger.error("Encountered an more than {} Ingest errors, streamId: {}", retryableIngestFailureThresholdCountThreshold, streamId);
                    streamMonitor.updateStreamState(streamId, StreamRuntimeError.RETRYABLE_INGEST_ERROR);
                    stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                    stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, streamId, " (INGEST)"));
                    stream.getStreamStatus().setErrorAction(errorAction);
                } else {
                    reconfigureStream(stream);
                }
                break;
            case INGEST_DISK_FULL_ERROR:
                // Stop stream if the ingest error has not be cleared within a threshold period
                // A ingest failure can be cleared by a subsequent successful ingest
                logger.error("Encountered a disk full Ingest error, streamId: {}", streamId);
                streamMonitor.updateStreamState(streamId, StreamRuntimeError.INGEST_DISK_FULL_ERROR);
                stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.DISK_FULL_ERROR_MESSAGE, streamId));
                stream.getStreamStatus().setErrorAction(errorAction);
                break;
            case INGEST_ERROR:
                // Stop stream if the ingest error has not be cleared within a threshold period
                // A ingest failure can be cleared by a subsequent successful ingest
                logger.error("Encountered a non-retriable Ingest error, streamId: {}", streamId);
                streamMonitor.updateStreamState(streamId, StreamRuntimeError.INGEST_ERROR);
                stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
                stream.getStreamStatus().setReason(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_INGEST_ERROR_MESSAGE, streamId, errorMessage));
                stream.getStreamStatus().setErrorAction(errorAction);
                break;
            default:
                break;
        }

        Callable<Boolean> streamErrorAction = stream.getStreamStatus().getErrorAction();

        if(streamErrorAction != null) {
            try {
                streamErrorAction.call();
            } catch (Exception exp) {
                logger.error("handleStreamError() - failed to stop stream, streamId: {}, error: {}", streamId, exp);
            }
        }
    }

    @Override
    public List<GetStreamStatusDTO> getStreams() {
        return siteManager.getStreams().stream().map(this::streamToStreamStatusDTO).collect(Collectors.toList());
    }

    private GetStreamStatusDTO streamToStreamStatusDTO(Stream stream) {
        GetStreamStatusDTO getStreamStatusDTO = new GetStreamStatusDTO();
        getStreamStatusDTO.setStreamId(stream.getId());
        getStreamStatusDTO.setStatus(stream.getStreamStatus().getCurrentState().get().externalStatus().toString());
        if (stream.getStreamStatus().getCurrentState().toString().equals(StreamStatus.STATE.ERROR.name())) {
            // TODO: Populate error type.
            getStreamStatusDTO.setMessage(stream.getStreamStatus().getReason());
        }
        return getStreamStatusDTO;
    }

    @Override
    public void configureStreams(StreamingConfigDTO streamingConfigDTO) {
        logger.debug("configureStreams(): executing scaling request from {}", streamingConfigDTO.getScalerID());
        Map<String, StreamConfigChangeRequestDTO> streams = streamingConfigDTO.getStreams();
        if (streams != null && streams.size() > 0) {
            for (StreamConfigChangeRequestDTO request : streams.values()) {
                try {
                    configureStream(request);
                } catch (InvalidStreamStateException | InvalidConfigException e) {
                    logger.error("configureStreams(): failed to configure stream {}: {}", request.getStreamId(), e);
                }
            }
        } else {
            logger.debug("configureStreams(): request from {} contains zero instructions", streamingConfigDTO.getScalerID());
        }
    }

    @Override
    public void onNewWorker(String streamId, String workerSystemId) {
        // this is called whenever a new worker comes online... if we are in the middle of autoscaling -> return true
        synchronized (scaleOperationByStreamIdMap) {
            ScaleOperation operation = scaleOperationByStreamIdMap.get(streamId);
            if (operation != null) {
                logger.debug("onNewWorker(): there ia an active scale-out operation in progress; streamId: {}", streamId);
                operation.onNewWorkerCheckingIn(workerSystemId);
            }
        }
    }

    // this is call to configure an individual stream based on provided request
    private void configureStream(StreamConfigChangeRequestDTO streamConfigRequest) throws InvalidConfigException, InvalidStreamStateException {
        String streamId = streamConfigRequest.getStreamId();
        logger.debug("configureStream(): streamId: {}", streamId);

        // validate the request
        if (!siteManager.isStreamExists(streamId)) {
            logger.error("configureStream(), stream {} does not exist", streamId);
            return;
        }

        switch (streamConfigRequest.getOperation()) {
            case AUTOSCALE_ENABLED:
                Autoscaler.get().enable(streamId);
                break;
            case AUTOSCALE_DISABLED:
                Autoscaler.get().disable(streamId);
                break;
            default:
                rescaleStream(streamConfigRequest);
                break;
        }
    }

    private void rescaleStream(StreamConfigChangeRequestDTO streamConfigRequest) throws InvalidConfigException, InvalidStreamStateException {
        String streamId = streamConfigRequest.getStreamId();
        Stream stream = this.siteManager.getStream(streamId);
        int originalWorkersCount = stream.getStreamAllocationPlan().numberOfWorkers();
        int partitionsCount = stream.getStreamAllocationPlan().getParitionSize();
        int targetWorkersCount = streamConfigRequest.getTarget();
        int maximumPossibleWorkers = Math.min(partitionsCount, MAXIMUM_WORKERS_PER_STREAM);

        if (targetWorkersCount > maximumPossibleWorkers) {
            logger.debug("configureStream(): request for {}, has too many workers: {}, reducing to {}", streamId, targetWorkersCount, maximumPossibleWorkers);
            targetWorkersCount = maximumPossibleWorkers;
        }
        if (targetWorkersCount < 1) {
            logger.debug("configureStream(): request for {}, has too few workers: {}, setting to 1", streamId, targetWorkersCount);
            targetWorkersCount = 1;
        }

        if (targetWorkersCount == originalWorkersCount) {
            logger.error("configureStream(): request for {}, has noop change: workers: {}", streamId, targetWorkersCount);
            return;
        }

        StreamStatus.STATE state = stream.getStreamStatus().getCurrentState().get();
        if (state != StreamStatus.STATE.DATA_TRANSFER_ACTIVE && state != StreamStatus.STATE.ACTIVE) {
            logger.error("configureStream(), stream {} is not in active state: {}", streamId, state);
            return;
        }

        Map<String, String> workersMap = new HashMap<>();   // map of "Id to systemId" of workers
        List<Worker> workers = siteManager.getWorkers(streamId);
        for (Worker worker : workers) {
            workersMap.put(worker.getId(), worker.getWorkerSystemId());
        }

        ScaleOperation operation;
        synchronized (scaleOperationByStreamIdMap) {
            if (scaleOperationByStreamIdMap.containsKey(streamId)) {
                // this is a guard against secondary scaling request (while the first one still in progress)
                logger.error("configureStream(), stream {} is already being scaled in/out", streamId);
                return;
            }

            operation = new ScaleOperation.ScaleOperationBuilder()
                    .stream(stream)
                    .streamId(streamId)
                    .originalWorkersCount(originalWorkersCount)
                    .partitionsCount(partitionsCount)
                    .partitions(getPartitionList(stream))
                    .workersMap(workersMap)
                    .targetWorkersCount(targetWorkersCount)
                    .streamConfigChangeRequestDTO(streamConfigRequest)
                    .workerOrchestratorService(workerOrchestratorService)
                    .siteManager(siteManager)
                    .build();

            scaleOperationByStreamIdMap.put(streamId, operation);
        }
        runScaleOperationAsync(operation);
    }

    private List<String> getPartitionList(Stream stream) throws InvalidConfigException {
        EventStreamingSystemService eventStreamingSystemService = eventStreamingSystemServiceFactory.get(stream.getSourceConfig().getSystemType());
        return eventStreamingSystemService.getTopicPartitionList(stream.getSourceConfig());
    }

    private void runScaleOperationAsync(ScaleOperation state) {
        Callable<Boolean> scaleOperation = () -> {
            try {
                logger.debug("runScaleOperationAsync(): scaling stream {}", state.getStreamId());
                state.scaleSequence();
                logger.debug("runScaleOperationAsync(): scaled stream {}", state.getStreamId());
            } catch (InvalidStreamStateException | InvalidConfigException e) {
                logger.error("runScaleOperationAsync(): failed to scale stream {}: {}", state.getStreamId(), e);
            } finally {
                logger.debug("runScaleOperationAsync(): removing stream {} from map of ongoing scale operations", state.getStreamId());
                synchronized (scaleOperationByStreamIdMap) {
                    // remove scale operation from list of ongoing scale tasks
                    scaleOperationByStreamIdMap.remove(state.getStreamId());
                    EventStore.onStreamConfigChange(state.getStreamId(), state.getWorkersCount());
                }
            }
            return true;
        };
        logger.trace("runScaleOperationAsync(): about to launch scaling stream operation {}", state.getStreamId());
        scaleOperationExecutor.submit(scaleOperation);
    }
}
