
package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.Stream;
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
     * Used by worker to report any work tasks it may have worked upon
     *
     * @param stream Stream associated with the task request
     * @param taskRequestDTO task request - this contains (optional) status of previous tasks worked on by worker
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     * @throws InvalidConfigException      when stream is not configured
     * @throws IngestExecutionException    when ingest sequence fails
     */
    StreamRuntimeError reportStatus(Stream stream, TaskRequestDTO taskRequestDTO) throws InvalidStreamStateException, 
            InvalidWorkerStateException, InvalidConfigException, IngestExecutionException;

    /**
     * Used by worker to report the status of a work task it worked on
     *
     * @param stream Stream workers belong to
     * @param consumeTaskStatusDTO Consume Task status
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     * @throws InvalidConfigException      when stream is not configured
     */
    StreamRuntimeError reportConsumeStatus(Stream stream, String workerId, ConsumeTaskStatusDTO consumeTaskStatusDTO)
            throws InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException;


    /**
     * Used by Site coordinator to queue up work for a Worker
     *
     * @param stream Stream to submit an action to 
     * @param ingestWorkerAction task for ingest worker
     * @return true if the task was enqueued. Tasks won't be enqueued for workers that are in ERROR state
     * @throws CapacityException           when worker queue is full
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     */
    boolean submitAction(Stream stream, IngestWorkerAction ingestWorkerAction) throws CapacityException, 
            InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException;

    /**
     * Used to fulfill ingest worker get new work request by querying the worker queue.
     *
     * @param stream Stream
     * @param workerId Worker Id for whom to fetch the work tasks
     * @return Task for the worker
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidWorkerStateException when the worker Id is invalid or worker is in an ERROR state
     * @throws InvalidConfigException      when stream is not configured
     */
    IngestWorkerAction fetchActions(Stream stream, final String workerId) throws InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException;

    /**
     * Used by Site Coordinator
     * Return a list of workers for stream after checking that worker is ONLINE
     *
     * @param stream Stream to get workers from
     * @return List of Online workers
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidConfigException      when stream is not configured
     */
    List<Worker> getActiveWorkers(Stream stream) throws InvalidStreamStateException, InvalidConfigException;

    /**
     * Returns the list af all workes assigned to the given stream
     * @param stream
     * @return
     * @throws InvalidConfigException
     * @throws InvalidStreamStateException
     */
    List<Worker> getAllWorkers(Stream stream) throws InvalidConfigException, InvalidStreamStateException;

    /**
     * Invalidates and cleans up workers for a Stream
     *
     * @param stream             Stream to unregister workers to
     */
    void unregisterIngestWorkers(Stream stream);

    /**
     * Registers Ingest workers for a stream.
     *
     * @param stream             Stream to register workers to
     * @throws InvalidStreamStateException when the stream is not active
     * @throws InvalidConfigException      when stream is not configured
     */
    void registerIngestWorkers(Stream stream) throws InvalidStreamStateException, InvalidConfigException;

    /**
     *
     * Gets worker Config
     *
     * @param stream Stream the worker is fetching the config for
     * @param workerId Worker Id for whom to fetch the work tasks
     * @return Worker Config
     * @throws InvalidConfigException      when stream is not configured
     */
    IngestWorkerAction fetchConfig(Stream stream, String workerId) throws InvalidConfigException;

    /**
     * reconfigure the workers for this stream by resetting the offset,
     * throws an exception if any worker cannot be reconfigured
     * @param stream
     * @throws InvalidStreamStateException
     * @throws InvalidConfigException
     */
    void reconfigureWorkers(Stream stream) throws InvalidStreamStateException, InvalidConfigException;

    /**
     * Method allocated necessary space to accommodate additional workers
     * @param stream to allocate workers to 
     * @param additionalWorkers
     * @throws InvalidConfigException
     */
    List<String> provisionWorkers(Stream stream, int additionalWorkers) throws InvalidConfigException, InvalidStreamStateException;

    /**
     * Diagnostic function to log the state of the worker manager
     * @param marker
     */
    void diagnose(String marker);
}
