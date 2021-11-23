package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.exceptions.SQLEErrorCodes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;

public class WorkerResource implements Worker {
    private static final  Logger logger = LoggerFactory.getLogger(WorkerResource.class);
    private String workerId;
    private WorkerStatus workerStatus;
    BlockingQueue<IngestWorkerAction> workerToDoActions;
    private String workerSystemId;
    private AtomicInteger readyRecordsCount;
    private AtomicInteger readyErrorRecordsCount;

    public WorkerResource(String workerId) {
        this.workerId = workerId;
        this.workerToDoActions = new LinkedBlockingQueue<>();
        this.workerStatus = new WorkerStatus();
        this.readyRecordsCount = new AtomicInteger(0);
        this.readyErrorRecordsCount = new AtomicInteger(0);
    }

    @Override
    public String getId() {
        return workerId;
    }

    @Override
    public WorkerStatus getWorkerStatus() {
        return workerStatus;
    }

    @Override
    public boolean offerToDo(IngestWorkerAction ingestWorkerAction) {
        if(getWorkerStatus().getState() == WorkerStatus.STATE.ERROR){
            logger.warn("Worker is in an error State. Can not accept new work workerId: {}",getId());
            return false;
        }
        return  workerToDoActions.offer(ingestWorkerAction);
    }

    @Override
    public BlockingQueue<IngestWorkerAction> getTodoQueue() {
        getWorkerStatus().setState(WorkerStatus.STATE.ONLINE);
        getWorkerStatus().setUpdatedTime(System.currentTimeMillis());
        return workerToDoActions;
    }

    @Override
    public void bind(String workerSystemId) {
        this.workerSystemId = workerSystemId;
        if (!this.workerStatus.compareAndSetState(WorkerStatus.STATE.NEW, WorkerStatus.STATE.BOUND)
        && !this.workerStatus.compareAndSetState(WorkerStatus.STATE.OFFLINE, WorkerStatus.STATE.BOUND)) {
            throw new IllegalStateException("Could transition worker state to BOUND, worker already bound");
        }
    }

    @Override
    public String getWorkerSystemId() {
        return workerSystemId;
    }

    @Override
    public void updateRecordCount(int recordsCount) {
        this.readyRecordsCount.set(recordsCount);
    }

    @Override
    public void updateErrorRecordsCount(int errorRecordsCount) {
        this.readyErrorRecordsCount.set(errorRecordsCount);
    }

    @Override
    public int getRecordsCount() {
        return readyRecordsCount.get();
    }

    @Override
    public int getErrorRecordCount() {
        return readyErrorRecordsCount.get();
    }
}
