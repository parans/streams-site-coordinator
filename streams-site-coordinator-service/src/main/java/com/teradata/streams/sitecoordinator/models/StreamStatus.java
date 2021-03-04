package com.teradata.streams.sitecoordinator.models;

public class StreamStatus {
    public enum STATE {CONFIGURED,DELETED,ACTIVE,STOPPED}
    private STATE currentState;
    private STATE desiredState;
    private long lastUpdated;

    public STATE getCurrentState() {
        return currentState;
    }

    public void setCurrentState(STATE currentState) {
        this.currentState = currentState;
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

    public void setLastUpdated(long lastUpdated) {
        this.lastUpdated = lastUpdated;
    }
}