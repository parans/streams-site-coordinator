package com.teradata.streams.sitecoordinator.services.scheduler;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;

/**
 * Abstract implementation of IngestTask. Includes common code to manage
 * IngestTaskStatus and pending signals
 * 
 * @author sp186129
 */
public abstract class AbstractIngestTask implements IngestTask {
    private static Logger logger = LoggerFactory.getLogger(AbstractIngestTask.class);

    private Stream stream;
    protected AtomicReference<IngestTaskStatus> taskStatus;
    private AtomicInteger readySignal;
    private AtomicBoolean terminateSignal;

    public AbstractIngestTask(Stream stream) {
        this.stream = stream;
        this.taskStatus = new AtomicReference<>(IngestTaskStatus.WAITING);
        this.readySignal = new AtomicInteger();
        this.terminateSignal = new AtomicBoolean();
    }

    @Override
    public int incrementReadySignalCount() {
        return readySignal.incrementAndGet();
    }

    @Override
    public void resetReadySignalCount() {
        readySignal.getAndSet(0);
    }

    @Override
    public int readySignalCount() {
        return readySignal.get();
    }

    @Override
    public void terminate() {
        terminateSignal.set(true);
    }

    @Override
    public boolean isTerminated() {
        return terminateSignal.get();
    }

    @Override
    public IngestTaskStatus getIngestTaskStatus() {
        return taskStatus.get();
    }

    /**
     * This is thread safe and non blocking
     * WAITING -> READY -> RUNNING -> TERMINATE
     * 
     * Valid transitions
     * WAITING ->(READY, BLOCKED, TERMINATE)
     * READY -> (RUNNING, WAITING, BLOCKED, TERMINATE)
     * BLOCKED -> (WAITING)
     * RUNNING -> ()
     * This function cannot transition a RUNNING task to any other state
     *
     * return true when state is updated, false if not
     * @throws InvalidStateException
     * when there is concurrent updates and updates from another thread
     *  
     */
    @Override
    public boolean setTaskStatus(IngestTaskStatus targetStatus) {
        boolean updated = true;
        logger.info("Updating task status for stream {} from: {} to: {}", this.stream.getId(), this.taskStatus.get(), targetStatus);
        switch (this.taskStatus.get()) {
            case RUNNING:
                if (targetStatus == IngestTaskStatus.READY) {
                    incrementReadySignalCount();
                    updated = false;
                } else if (targetStatus == IngestTaskStatus.TERMINATE) {
                    terminate();
                    updated = false;
                } else if (targetStatus == IngestTaskStatus.RUNNING) {
                    updated = false;
                }  else if (targetStatus == IngestTaskStatus.BLOCKED) {
                    resetReadySignalCount();    // we need this call to prevent subsequent insert-select from running
                    throw new InvalidStateException("Invalid RUNNING -> " + targetStatus);
                }else {
                    throw new InvalidStateException("Invalid RUNNING -> " + targetStatus);
                }
                break;
            case WAITING:
                if (targetStatus == IngestTaskStatus.RUNNING) {
                    throw new InvalidStateException("Invalid WAITING -> RUNNING");
                } else if (targetStatus == IngestTaskStatus.WAITING) {
                    updated = false;
                } else {
                    updated = this.taskStatus.compareAndSet(IngestTaskStatus.WAITING, targetStatus);
                    if (!updated) {
                        throw new InvalidStateException("State mismatch Expected, current:" + IngestTaskStatus.WAITING
                                + "," + this.taskStatus.get());
                    }
                }
                break;
            case READY:
                if (targetStatus == IngestTaskStatus.READY) {
                    updated = false;
                } else {
                    updated = this.taskStatus.compareAndSet(IngestTaskStatus.READY, targetStatus);
                    if (!updated) {
                        throw new InvalidStateException("State mismatch Expected, current:" + IngestTaskStatus.READY
                                + "," + this.taskStatus.get());
                    }
                }
                break;
            case BLOCKED:
                if(targetStatus == IngestTaskStatus.READY || targetStatus == IngestTaskStatus.RUNNING) {
                    throw new InvalidStateException("Invalid BLOCKED -> " + targetStatus);
                } else if (targetStatus == IngestTaskStatus.BLOCKED) {
                    updated = false;
                } else {
                    updated = this.taskStatus.compareAndSet(IngestTaskStatus.BLOCKED, targetStatus);
                    if (!updated) {
                        throw new InvalidStateException("State mismatch Expected, current:" + IngestTaskStatus.BLOCKED
                                + "," + this.taskStatus.get());
                    }
                }
                break;
            case TERMINATE:
                if (targetStatus != IngestTaskStatus.TERMINATE) {
                    throw new InvalidStateException("Invalid " + this.taskStatus.get() + "->" + targetStatus);
                }
        }
        logger.debug("task status {}, {}, {}", this.taskStatus.get(), readySignalCount(), isTerminated());
        return updated;
    }

    @Override
    public Stream getStream() {
        return stream;
    }
}
