package com.teradata.streams.sitecoordinator.models;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Provides Ingest worker State
 * @author  av25051
 */
public class WorkerStatus {
    public enum STATE {
        NEW /*Worker is registered internally*/,
        BOUND /*Ingest worker process has received a config*/,
        ONLINE /*Ingest worker process has checked in*/,
        OFFLINE /*Ingest worker process has not checked in within an interval*/,
        ERROR,
        STOPPING
    }
    private AtomicReference<STATE> state;
    private long updatedTime;
    private  String errorStatusString;

    @Override
    public String toString() {
        return "WorkerStatus{" +
                "state=" + state +
                ", updatedTime=" + updatedTime +
                ", errorStatusString='" + errorStatusString + '\'' +
                '}';
    }

    public WorkerStatus() {
        this.state = new AtomicReference<>(STATE.NEW);
        this.updatedTime = System.currentTimeMillis();
    }

    public boolean markOfflineIfNotUpdatedSince(long sinceTime){
        if (this.updatedTime < sinceTime){
            setState(STATE.OFFLINE);
            return  true;
        }
        return  false;
    }

    public STATE getState() {
        return state.get();
    }

    public void setState(STATE state) {
        this.state.set(state);
    }

    public boolean compareAndSetState(STATE expected, STATE newValue) {
        return this.state.compareAndSet(expected, newValue);
    }

    public long getUpdatedTime() {
        return updatedTime;
    }

    public void setUpdatedTime(long updatedTime) {
        this.updatedTime = updatedTime;
    }

    public String getErrorStatusString() {
        return errorStatusString;
    }

    public void setErrorStatusString(String errorStatusString) {
        this.errorStatusString = errorStatusString;
    }
}