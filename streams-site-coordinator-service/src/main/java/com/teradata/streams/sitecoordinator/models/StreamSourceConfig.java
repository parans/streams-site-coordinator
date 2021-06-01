package com.teradata.streams.sitecoordinator.models;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.SystemType;
import com.fasterxml.jackson.annotation.JsonSubTypes.Type;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.EXISTING_PROPERTY, property = "systemType")
@JsonSubTypes({ @Type(value = KafkaStreamSourceConfig.class, name = "KAFKA"),
	@Type(value = KinesisStreamSourceConfig.class, name = "KINESIS") })
public abstract class StreamSourceConfig {
	protected SystemType systemType;

	public abstract SystemType getSystemType();

	public void setSystemType(SystemType systemType) {
		this.systemType = systemType;
	}
    
	public abstract void setPartitonsForWorker(Stream stream, String workerId);

	public abstract StreamSourceConfig copy();
}
