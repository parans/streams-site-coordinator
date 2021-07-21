package com.teradata.streams.sitecoordinator.dto.worker;

public enum ErrorCategory {
    
    STREAM_CONSUME_ERROR("StreamConsumeError"),
    STREAM_SHRED_ERROR("StreamShredError"),
    STREAM_INGEST_ERROR("StreamIngestError"),
    SYSTEM_ERROR("SystemError"),
    STREAM_CONFIG_ERROR("StreamConfigError");
    
    private String value;
    
    ErrorCategory(String val) {
	this.value = val;
    }
    
    @Override
    public String toString() {
	return value;
    }
}
