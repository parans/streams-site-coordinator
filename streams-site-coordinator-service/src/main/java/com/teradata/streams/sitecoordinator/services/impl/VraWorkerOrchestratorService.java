package com.teradata.streams.sitecoordinator.services.impl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

/**
 * This class is initialized in a dev/local setup. This class is a noop. This class does not orchestrate
 * workers on the dev/local setup. The noop ensures that stream operations(start/stop) do not fail
 * @author sp186129
 *
 */
public class VraWorkerOrchestratorService implements WorkerOrchestratorService {
    
    private static final Logger logger = LoggerFactory.getLogger(VraWorkerOrchestratorService.class);
    
    @Override
    public void spawnWorkers(Stream stream) throws WorkerOrchestratorException {
        //Do nothing on dev/local setup
        logger.warn("Workers cannot be provisioned in this setup, nop");
    }

    @Override
    public void destroyWorkers(Stream stream) throws WorkerOrchestratorException {
        // Do nothing on dev/local setup
        logger.warn("No workers provisioned in this setup, nop");
    }

    @Override
    public void deleteAllWorkers() throws WorkerOrchestratorException {
        // Do nothing on dev/local setup 
        logger.warn("No workers provisioned in this setup, nop");
    }

    @Override
    public void destroyWorkerInstance(String streamId, String workerSystemId) {
        // Do nothing on dev/local setup
        logger.warn("No workers provisioned in this setup, nop");
    }

    @Override
    public String getPrivateIpAddress() {
        // Do nothing on dev/local setup
        logger.warn("No ip address is being returned in this setup, nop");
        return null;
    }
}
