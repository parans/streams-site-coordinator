package com.teradata.streams.sitecoordinator.models;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.annotation.JsonSubTypes.Type;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "action")
@JsonSubTypes({ @Type(value = IngestWorkerConsumeAction.class, name = "consume"),
	@Type(value = IngestWorkerTransferAction.class, name = "transfer") })
public abstract class IngestWorkerAction {
    private String streamId;
    private String workerId;
    //Change to ENUM
    private String action;

    public abstract String getAction();

    public void setAction(String action) {
	this.action = action;
    }

    public String getStreamId() {
	return streamId;
    }

    public void setStreamId(String streamId) {
	this.streamId = streamId;
    }

    public String getWorkerId() {
	return workerId;
    }

    public void setWorkerId(String workerId) {
	this.workerId = workerId;
    }
}
