package com.teradata.streams.sitecoordinator.models;

/**
 * Provides Ingest worker State
 * @author  av25051
 */
public class WorkerStatus {
    public enum STATE {NEW,ONLINE,OFFLINE,ERROR}
    private STATE state;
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
        this.state = STATE.NEW;
        this.updatedTime = System.currentTimeMillis();
    }

    public STATE getState() {
        return state;
    }

    public void setState(STATE state) {
        this.state = state;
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