package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class StreamManagerImpl implements StreamManager {
    private static final Logger logger = LoggerFactory.getLogger(StreamManagerImpl.class);
    
    @Autowired
    private DataIngestQueryManager dataIngestQueryManager;

    @Autowired
    private StreamValidationService streamValidationService;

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

    private void setAndReportError(Stream stream, String message) {
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
        stream.getStreamStatus().setReason(message);
        try {
            managementPlane.reportStreamStatus(stream);
        } catch (CoordinatorManagerException e) {
           logger.error("Error reporting to management plane:{}", e);
        }
    }
    /**
     *
     * @param stream Stream
     * @throws InvalidConfigException      when stream is not configured
     */
    void validateConfiguration(Stream stream) throws InvalidConfigException {
        streamValidationService.validateSourceConfig(stream);
        logger.debug("validateConfiguration() Source Config OK - streamId: {}", stream.getId());
        streamValidationService.validateColumnConfig(stream);
        logger.debug("validateConfiguration() Translation Rules OK - streamId: {}", stream.getId());
        streamValidationService.validateErrorTableColumnConfig(stream);
        logger.debug("validateConfiguration() Error Config OK - streamId: {}", stream.getId());
    }

    @Override
    public void startStream(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException{
        final String streamId = startStreamRequestDTO.getStreamId();
        logger.info("startStream()  Begin streamId: {}", streamId);

        Stream stream = new StreamResource(startStreamRequestDTO);
        // Validate Stream
        logger.debug("startStream() Begin Validation streamId: {}", streamId);
        validateConfiguration(stream);
        logger.info("startStream() Validation OK - streamId: {}", streamId);
        // Async - Start Stream
        Runnable startStreamTask = () -> {
            try {
                startStreamSequence(stream);
            } catch (Exception e) {
                // Start Stream Task is async.Just log the error here.
                // We are not checking the status of startStreamTask as of now.
                // There is no use of rethrowing this error
                logger.warn("startStream() - FAILED to start stream streamId: {}",streamId,e);
                setAndReportError(stream, e.getMessage());
            }
        };
        siteCoordinatorScheduler.submitTask(startStreamTask);

    }
    void startStreamSequence(Stream stream) throws InvalidConfigException,
            IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException {
        String streamId = stream.getId();
        logger.info("startStreamSequence() begin - streamId: {}",streamId);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.NEW);
        // 1. Get stream allocation plan
        StreamAllocationPlan streamAllocationPlan = provisionerService.provision(stream);
        stream.setStreamAllocationPlan(streamAllocationPlan);
        // 2. Register Stream with Site Manager - this registers workers too
        this.siteManager.registerStream(stream);
        // 3. Provision Workers for the Stream
        this.workerOrchestratorService.spawnWorkers(stream);
        //report status of the stream to the control plane
        this.managementPlane.reportStreamStatus(stream);
        // 4. Register ingest tasks
        dataIngestScheduler.submit(new DefaultIngestTask(dataIngestQueryManager, stream));
        // 5. Mark Stream as STARTED
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
        logger.info("startStreamSequence() completed - streamId: {}",streamId);
    }

    @Override
    public void stopStream(String streamId) throws InvalidConfigException {
        logger.info("stopStream() begin - streamId: {}",streamId);
        // Get validated stream
        final Stream stream = siteManager.getStream(streamId);
        // Async - Start Stream
        Runnable stopStreamTask = () -> {
            try {
                stopStreamSequence(stream);
            } catch (Exception e) {
                // Stop Stream Task is async.Just log the error here.
                // We are not checking the status of stopStreamTask as of now.
                // There is no use of rethrowing this error
                logger.warn("stopStream() - FAILED to stop stream streamId: {}",streamId,e);
            }
        };
        siteCoordinatorScheduler.submitTask(stopStreamTask);
    }

    void stopStreamSequence(Stream stream) throws InvalidStreamStateException, InvalidConfigException, WorkerOrchestratorException {
        String streamId = stream.getId();
        logger.info("stopStreamAction() begin - streamId: {}",streamId);
        // 1. Remove scheduled tasks for the worker
        this.dataIngestScheduler.signalTerminate(streamId);
        // 2. Invalidate Stream with Site Manager - this invalidates workers too
        this.siteManager.unregisterStream(streamId);
        // 3. Deallocate Provisioned Containers for the Stream
        this.workerOrchestratorService.destroyWorkers(stream);
        // 4. Set Stream state to STOPPED
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);
        logger.info("stopStreamAction() completed - streamId: {}",streamId);
    }


    @Override
    public void updateConsumeStatus(String streamId, int readyForIngestCount) throws InvalidConfigException {
        Stream stream = siteManager.getStream(streamId);
        StreamStatus streamStatus = stream.getStreamStatus();
        streamStatus.getReadyForIngestRecordCount().addAndGet(readyForIngestCount);
        streamStatus.setLastConsumeUpdateTime(System.currentTimeMillis());
    }

    @Override
    public void updateIngestStatus(String streamId, boolean ingestOk, int ingestedCount) throws InvalidConfigException {
        logger.info("updateIngestStatus()  Begin - streamId: {} ,ingestStatusSuccess :{}, ingestCount: {}",streamId,
                ingestOk,ingestedCount);
        Stream stream = siteManager.getStream(streamId);
        StreamStatus streamStatus = stream.getStreamStatus();
        // Set the stream state to ACTIVE if it was DATA_TRANSFER_ACTIVE .Noting for other states
        streamStatus.getCurrentState().compareAndSet(StreamStatus.STATE.DATA_TRANSFER_ACTIVE, StreamStatus.STATE.ACTIVE);
        streamStatus.setLastIngestUpdateTime(System.currentTimeMillis());
        if (ingestOk) {
            streamStatus.getIngestRetryFailureCount().set(0);
            streamStatus.getReadyForIngestRecordCount().addAndGet(-ingestedCount);
            logger.info("updateIngestStatus()  - streamId:{}, NEW readyForIngestRecordCount :{}",
                    streamId, streamStatus.getReadyForIngestRecordCount().get());
            // @TODO Update Management Plane
            // @TODO Tell workers associated with stream to clean up their buffers
        } else {
            streamStatus.getIngestRetryFailureCount().addAndGet(1);
        }

        // @TODO - What if too many Retry counts
        // Should the stream be put in an ERROR state ?
        // Notify Management Plane

    }

    @Override
    public boolean isAvailableForIngest(String streamId) throws InvalidConfigException {
        // @TODO - Implement Logic to indicate that the Stream is currently Ingest-able
        //  based on Stream State and Scheduling Strategy
        // default true
        return true;
    }

}
