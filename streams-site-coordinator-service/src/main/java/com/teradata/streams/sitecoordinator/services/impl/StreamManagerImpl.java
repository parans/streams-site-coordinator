package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class StreamManagerImpl implements StreamManager {
    Logger logger = LoggerFactory.getLogger(StreamManagerImpl.class);
    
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

    /**
     *
     * @param stream Stream
     * @throws InvalidConfigException      when stream is not configured
     */
    void validateConfiguration(Stream stream) throws InvalidConfigException {
        try {
            streamValidationService.validateSourceConfig(stream);
            streamValidationService.validateColumnConfig(stream);
        } catch (Throwable th) {
            logger.warn("Failed to validate resources needed for stream activation, stream: {}", stream, th);
            throw new InvalidConfigException("Failed to validate resources needed for stream activation");
        }
    }


    @Override
    public void startStream(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException{
        final String streamId = startStreamRequestDTO.getStreamId();
        logger.info("startStream()  Begin streamId: {}", streamId);

        StreamResource stream = StreamResource.from(startStreamRequestDTO);
        // Validate Stream
        logger.debug("startStream() Begin Validation streamId: {}", streamId);

        streamValidationService.validateSourceConfig(stream);
        streamValidationService.validateColumnConfig(stream);
        logger.debug("startStream() Validation OK streamId: {}", streamId);

        Runnable startStreamTask = () -> {

            //StreamAllocationPlan is the output of function
			try {
				StreamAllocationPlan sap = provisionerService.provision(stream);
				stream.setStreamAllocationPlan(sap);
			} catch (InvalidConfigException e1) {
				logger.error("startStream() - StreamAllocationPlan failed streamId: {}", streamId, e1);
			}

            logger.info("startStream()  StreamAllocation Plan Created streamId: {}", streamId);

            //Orchestrator service handles the allocation of workers asynchronously
            // This will get the workers provisioned
            workerOrchestratorService.orchestrate(stream);
            logger.info("startStream()  Resources Provisioned streamId: {}", streamId);

            //TODO : report status of stream PROVISIONED on Control Plane

            /*
                Register the Stream with Site Manager.
                Site Manager will take care of setting up worker configuration
                and notifying the Control plane on task completion
             */
            try {
                siteManager.registerStream(stream);
                logger.info("startStream()  Stream Registered streamId: {}", streamId);

            } catch (InvalidConfigException e) {
                logger.error("startStream()  Failed to start stream streamId: {}", streamId, e);
            }

            // stop gap
            // @TODO - Implement Logic to schedule the ingests on the Stream based on some strategy
            // which could include parameters such as
            // -  Number of records available to ingest
            // -  Stream Priority
            // -  Prior Error count / retries etc ...
            try {
                dataIngestScheduler.submit(new DefaultIngestTask(dataIngestQueryManager, stream));
            } catch (IngestSchedulerException e) {
                logger.error("Submit failed" + e);
                return;
            }
            // Set Stream State ACTIVE
            stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);

        };
        siteCoordinatorScheduler.submitTask(startStreamTask);

    }

    @Override
    public void stopStream(String streamId) throws InvalidConfigException {
        // @TODO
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
