package com.teradata.streams.sitecoordinator.models;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public class StreamStatus {

    /**
     * Stream lifecycle state changes
     * NEW -> CONFIGURED -> CREATED -> loop(ACTIVE -> DATA_TRANSFER_ACTIVE -> ACTIVE)  -> STOPPED -> DELETED
     */
    public enum STATE {
        NEW,// Stream object has not yet been validated
        CONFIGURED, // Validated not started
        CREATED, // Resources provisioned, tasks not scheduled
        ACTIVE,// Resources provisioned , tasks scheduled
        DATA_TRANSFER_ACTIVE,// Resources provisioned , tasks scheduled
        STOPPED, // Resources provisioned, tasks not scheduled
        DELETED// Resources de provisioned
        }

    public StreamStatus() {
        this.currentState = new AtomicReference<>(STATE.NEW);
        this.newRecordsAvailable = new AtomicLong(0);
    }

    private AtomicReference<STATE> currentState;
    private STATE desiredState;
    private long lastUpdated;
    private AtomicLong newRecordsAvailable;
    private String reason;
    public STATE getCurrentState() {
        return currentState.get();
    }

    public void setCurrentState(STATE currentState) {
        this.currentState.set(currentState);
    }

    public boolean setNewStateWhenCurrentStateExpected(STATE expectedState,STATE newState) {
        return  currentState.compareAndSet(expectedState,newState);
    }

    public STATE getDesiredState() {
        return desiredState;
    }

    public void setDesiredState(STATE desiredState) {
        this.desiredState = desiredState;
    }

    public long getLastUpdated() {
        return lastUpdated;
    }

    public Long getAvailableRecordCount(){
        return newRecordsAvailable.get();
    }

    public void increaseAvailableRecordCount(long count){
        newRecordsAvailable.addAndGet(count);
    }

    public void decreaseAvailableRecordCount(long count){
        newRecordsAvailable.addAndGet(-count);
    }

    public void setLastUpdated(long lastUpdated) {
        this.lastUpdated = lastUpdated;
    }

    public String getReason() {
        return reason;
    }

    public void setStopped(String reason) {
        this.setCurrentState(STATE.STOPPED);
        this.setLastUpdated(System.currentTimeMillis());
        this.reason = reason;

    }
}