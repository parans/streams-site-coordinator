
package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskResponseDTO;
import com.teradata.streams.sitecoordinator.exceptions.CapacityException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidWorkerStateException;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.Worker;

import java.util.List;

/**
 * Interface for Site coordinator to interact with workers
 * + Keeps a track of HEALTHY/UNHEALTHY workers
 * + Site coordinator can queue up requests for workers
 * + When worker call for fetch actions , worker status is set to Active
 * + This also checks the status of workers on a scheduled basis and marks them offline if no new work request
 * has arrived with in some time.
 *
 * @author av250051, sp186129
 */
public interface WorkerManager {
    /**
     * Used by worker to report the status of a work task it worked on
     *
     * @param taskResponseDTO Response for a task worked on by worker
     * @throws InvalidStreamStateException when the stream is not active

     */
    void reportStatus(TaskResponseDTO taskResponseDTO) throws InvalidStreamStateException,InvalidWorkerStateException;


    /**
     * Used by Site coordinator to queue up work for a Worker
     *
     * @param ingestWorkerAction task for ingest worker
     * @return true if the task was enqueued. Tasks won't be enqueued for workers that are in ERROR state
     * @throws CapacityException  when worker queue is full
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     */
    boolean submitAction(IngestWorkerAction ingestWorkerAction) throws CapacityException, InvalidStreamStateException,InvalidWorkerStateException;

    /**
     * Used to fulfill ingest worker get new work request by querying the worker queue.
     *
     * @param streamId Unique Stream Id
     * @param workerId Worker Id for whom to fetch the work tasks
     * @return List of Tasks for the worker
     * @throws InvalidStreamStateException when the stream is in an invalid state
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     */
    List<IngestWorkerAction> fetchActions(final String streamId, final String workerId) throws InvalidStreamStateException, InvalidWorkerStateException;

    /**
     * Used by Site Coordinator
     * Return a list of workers for stream after checking that worker is ONLINE
     *
     * @param streamId Unique Stream Id
     * @return List of Online workers
     * @throws InvalidStreamStateException when the stream is in an invalid state
     */
    List<Worker> getActiveWorkers(String streamId) throws InvalidStreamStateException;


    /**
     * Registers Ingest workers for a stream.
     *
     * @param streamId             Unique Stream Id
     * @param streamAllocationPlan Steam Allocation plan containing workerId List
     * @throws InvalidStreamStateException If workers are already assigned to the Stream
     */
    void registerIngestWorkers(String streamId, StreamAllocationPlan streamAllocationPlan) throws InvalidStreamStateException;
}
