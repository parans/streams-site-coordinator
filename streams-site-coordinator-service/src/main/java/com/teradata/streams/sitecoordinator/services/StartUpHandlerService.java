package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;

public class StartUpHandlerService {

    private static Logger log = LoggerFactory.getLogger(StartUpHandlerService.class);

    @Autowired
    private WorkerOrchestratorService workerOrchestratorService;

    @Autowired
    private CoordinatorManagerService coordinatorManagerService;


    @Value("${site-coordinator.site.bootstrap.enabled:false}")
    private boolean bootStrapEnabled;

    public void bootstrap() throws InvalidConnectionStateException {

        if(!bootStrapEnabled) {
            log.info("Skipping bootstrap process as its not enabled");
            return;
        }

        try {
            
            log.info("Deleting all ingest workers at Site coordinator startup");
            // delete all the workers at startup 
            workerOrchestratorService.deleteAllWorkers();
            // send Bootstrap
            coordinatorManagerService.bootstrapRequest();

        } catch (Exception e) {
            log.error("Unable to bootstrap due to ", e);
            throw new InvalidConnectionStateException("Unable to bootstrap", e);
        }
    } 
}
