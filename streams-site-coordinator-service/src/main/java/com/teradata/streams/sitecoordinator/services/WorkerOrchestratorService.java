package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;

public interface WorkerOrchestratorService {


    public static final String SITE_COORDINATOR_URL_ENV = "SITE_COORDINATOR_URL";

    public static final String STREAM_ID_ENV = "STREAM_ID";

    public static final String WORKER_ID_ENV = "WORKER_ID";

    public static final String WORKER_SYNC_PERIOD_ENV="SYNC_PERIOD";

    public static final String WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV="BYTE_BUFFER_QUEUE_SIZE";

    public static final String WORKER_FETCH_CONFIG_RETRIES_ENV="FETCH_CONFIG_RETRIES";

    public static final String WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV="FETCH_CONFIG_SYNC_INTERVAL";

    public static final String WORKER_BUFFER_SIZING_FACTOR_ENV="BUFFER_SIZING_FACTOR";

    public static final String WORKER_DATADOG_ENABLED = "DATADOG_ENABLED";

    public static final String WORKER_DATADOG_HOST = "DATADOG_HOST";

    public static final String WORKER_DATADOG_POLLING_FREQUENCY_MS = "DATADOG_POLLING_FREQUENCY_MS";

    public static final String DEPLOYMENT_PLATFORM = "DEPLOYMENT_PLATFORM";

    public static final String WORKER_DATADOG_STEP_MS = "DATADOG_STEP_MS";

    public static final String WORKER_DATADOG_TAG_ENV = "DATADOG_TAG_ENV";

    public static final String WORKER_DATADOG_TAG_PROVIDER = "DATADOG_TAG_PROVIDER";

    public static final String WORKER_DATADOG_TAG_SITE_ID = "DATADOG_TAG_SITE_ID";

    public static final String TYPE = "type";

    public static final String WORKER_JAVA_OPTIONS = "JDK_JAVA_OPTIONS";

    public static final String STREAMS_CUSTOMER_ID = "STREAMS_CUSTOMER-ID";

    public static final String SITE_COORDINATOR_REGION_ENV="SITE_COORDINATOR_REGION";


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
