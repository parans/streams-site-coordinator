package com.teradata.streams.sitecoordinator.models;

public class StreamErrorCount {
    private int count;
    private long errorStateBeginTimeMs;

    public StreamErrorCount() {
        this.errorStateBeginTimeMs = System.currentTimeMillis();
        this.count = 0;
    }

    public int getCount() {
        return count;
    }

    public void increaseCount(int count) {
        this.count += count;
    }

    public long getErrorStateBeginTimeMs() {
        return errorStateBeginTimeMs;
    }
}
