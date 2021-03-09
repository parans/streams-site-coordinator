package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidWorkerStateException;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class StreamManagerImpl implements StreamManager {
    Logger logger = LoggerFactory.getLogger(StreamManagerImpl.class);

    @Autowired
    private StreamValidationService streamValidationService;

    @Autowired
    private SiteCoordinatorSchedulerService siteCoordinatorScheduler;

    @Autowired
    private ProvisionerService provisionerService;

    @Autowired
    private WorkerOrchestratorService workerOrchestratorService;

    @Autowired
    private  DataImportScheduler dataImportScheduler;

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
            StreamAllocationPlan sap = provisionerService.provision(stream);
            stream.setStreamAllocationPlan(sap);

            logger.info("startStream()  StreamAllocation Plan Created streamId: {}", streamId);

            //Orchestrator service handles the allocation of workers asynchronously
            // This will get the workers provisioned
            //  TODO: Define exceptions / catch if andy and report
            workerOrchestratorService.orchestrate(sap);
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

            // TODO Register scheduled ingests logic
            dataImportScheduler.submit(stream,new DefaultStreamSchedule());

        };
        siteCoordinatorScheduler.submitTask(startStreamTask);

    }

    @Override
    public void stopStream(String streamId) throws InvalidConfigException {
        Stream stream = siteManager.getStream(streamId);
        stream.getStreamStatus().setStopped("API CALL");
    }

}
