package com.teradata.streams.sitecoordinator.dto.worker;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.List;
import java.util.Map;

@Schema(
        name = "ConsumeTask",
        description = "Worker Task definition to pull records from stream server. Also provides signal for STARTING, STOPPING or ALTERING the consumption process.")
public class ConsumeTaskDTO {
    @NotBlank
    @Schema(example = "6356ef02-6273-11eb-ae93-0242ac130002",
            description = "Unique Task ID")
    private String taskId;

    @NotBlank
    @Schema(example = "{\"streamId\":\"6356ef02-6273-11eb-ae93-0242ac130002\"}",
            description = "Details of the stream to start consuming data")
    private Object streamSource;

    @Schema(example = "{\"0\":\"100000\",\"1\":\"100000\",\"2\":\"0\"}",
            description = "Use for start consuming .A map of offsets keyed by partition/shard ID and offset as value. If same partition id is present in offset and stopPartitions. stop takes precidence")
    private Map<String, String> offsets;

    @NotBlank
    @Schema(example = "{\"dataFormat\":\"json\"}",
            description = "Details of how to shred the data")
    private Object shredConfig;

    @Schema(example = "[\"0\",\"2\"]",
            description = "Use for stop consuming. An array of partitions to stop consuming. Site coordinator sends this message when a partition no longer applies or if it wants to assign a partition to a different worker to accommodate autoscaling.Any staged records from the stopped partition should still be transferred but no new records from this partition should be staged")
    private List<String> stopPartitions;

    public String getTaskId() {
        return taskId;
    }

    public void setTaskId(String taskId) {
        this.taskId = taskId;
    }

    public Object getStreamSource() {
        return streamSource;
    }

    public void setStreamSource(Object streamSource) {
        this.streamSource = streamSource;
    }

    public Map<String, String> getOffsets() {
        return offsets;
    }

    public void setOffsets(Map<String, String> offsets) {
        this.offsets = offsets;
    }

    public Object getShredConfig() {
        return shredConfig;
    }

    public void setShredConfig(Object shredConfig) {
        this.shredConfig = shredConfig;
    }

    public List<String> getStopPartitions() {
        return stopPartitions;
    }

    public void setStopPartitions(List<String> stopPartitions) {
        this.stopPartitions = stopPartitions;
    }
}
