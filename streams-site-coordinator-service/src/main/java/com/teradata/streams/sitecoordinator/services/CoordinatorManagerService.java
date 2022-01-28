package com.teradata.streams.sitecoordinator.services;

import java.io.IOException;
import java.net.URISyntaxException;

import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * Interface to obfuscate management plane interactions
 * @author sp186129
 *
 */
public interface CoordinatorManagerService {
    
    /**
     * Reports the stream status to the management plane
     * @param stream
     * @throws URISyntaxException
     * @throws IOException
     * @throws InterruptedException
     */
    void reportStreamStatus(Stream stream) throws CoordinatorManagerException;

    /**
     * Sends stream offsets to the Management plane
     * @param stream
     * @throws CoordinatorManagerException when communication fails with Management Plane
     */
    void reportStreamOffsets(Stream stream) throws CoordinatorManagerException;


    /**
     * BootStrap Request is sent by the site coordinator to tell the management plane on startup
     * This helps the management plane to resend all the start stream requests so that we can restore 
     * the site coordinator state
     */
    void bootstrapRequest(String privateIpAddress) throws CoordinatorManagerException;
}
