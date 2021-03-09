package com.teradata.streams.sitecoordinator.models;

import java.util.concurrent.BlockingQueue;

public interface Worker {
    String getId();
    WorkerStatus getWorkerStatus();
    boolean offerToDo(IngestWorkerAction ingestWorkerAction);
    BlockingQueue<IngestWorkerAction> getTodoQueue();

}
