package com.teradata.streams.sitecoordinator.models;

import java.util.concurrent.BlockingQueue;

public interface Worker {
    String getId();
    WorkerStatus getWorkerStatus();
    boolean offerToDo(IngestWorkerAction ingestWorkerAction);
    BlockingQueue<IngestWorkerAction> getTodoQueue();

    /**
     * Binds the systemId of the ingest worker to this Worker Instance,
     * Also transitions the internal state of the Worker to BOUND
     * @param workerSystemId
     */
    void bind(String workerSystemId);
    String getWorkerSystemId();
}
