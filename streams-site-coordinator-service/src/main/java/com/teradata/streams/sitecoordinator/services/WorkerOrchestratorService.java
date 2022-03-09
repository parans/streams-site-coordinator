package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;

public interface WorkerOrchestratorService {
    
    /**
     * spawn workers based on {@link StreamAllocationPlan}
     * @param stream
     * @throws WorkerOrchestratorException
     * @throws WorkerTimedWaitException
     */
    void spawnWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException;

    /**
     * update workers count
     * @param stream
     * @param targetCount
     * @throws WorkerOrchestratorException
     * @throws WorkerTimedWaitException
     */
    void updateWorkers(Stream stream, int targetCount) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException;

    /**
     * destroy workers, handle implementation details for each platform
     * @param stream
     * @throws WorkerOrchestratorException
     * @throws WorkerTimedWaitException
     */
    void destroyWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException;

    /**
     * Destroy all ingest workers.
     * @throws WorkerOrchestratorException
     * @throws WorkerTimedWaitException
     */
    void deleteAllWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException;

    /**
     * Destroy single instance of ingest worker
     * @param streamId
     * @param workerSystemId
     */
	void destroyWorkerInstance(String streamId, String workerSystemId);

    /**
     * Return the private IP address of the host where SC will be hosted.
     * This IP address will be used to update the site gateway target group.
     */
	String getPrivateIpAddress();
}
