package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

@Service
public class StartUpHandlerService {

    private static Logger log = LoggerFactory.getLogger(StartUpHandlerService.class);

    private final WorkerOrchestratorService workerOrchestratorService;
    private final CoordinatorManagerService coordinatorManagerService;
    
    @Value("${site-coordinator.site.bootstrap.enabled:true}")
    private boolean bootStrapEnabled;
    
    public StartUpHandlerService(WorkerOrchestratorService workerOrchestratorService, 
                                 CoordinatorManagerService coordinatorManagerService) {
        this.workerOrchestratorService = workerOrchestratorService;
        this.coordinatorManagerService = coordinatorManagerService;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void bootstrap() throws InvalidConnectionStateException {
        if(!bootStrapEnabled) {
            log.info("Skipping bootstrap process as its not enabled");
            return;
        }

        try {
            String privateIpAddress = workerOrchestratorService.getPrivateIpAddress();
            log.info("Deleting all ingest workers at Site coordinator startup");
            // delete all the workers at startup 
            workerOrchestratorService.deleteAllWorkers();
            // send Bootstrap
            coordinatorManagerService.bootstrapRequest(privateIpAddress);

        } catch (Exception e) {
            log.error("Unable to bootstrap due to ", e);
            throw new InvalidConnectionStateException("Unable to bootstrap", e);
        }
    }
}
