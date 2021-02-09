package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.List;

@Schema(
        name = "KafkaConsumerOffsets",
        description = "Configuration with kafka topic name and optionally the list of partition,startOffset")
public class KafkaConsumerOffsetsDTO {
    @NotBlank(message = "KafkaConsumerOffsets->topicName should not be blank")
    @Schema(name = "topicName",
            example = "arrivals.topic",
            description = "Qualified topic name")
    private String topicName;

    @Schema(name = "maxBatchSizeCount",
            example = "4096",
            description = "Max size of the batch of records to read from Kafka in a single poll call")
    private Integer maxBatchSizeCount;

    @Schema(name = "pollTimeOutMs",
            example = "500",
            description = "Polling timeout in milliseconds")
    private Integer pollTimeOutMs;

    @Schema(name = "partitionOffsets",
            example = "[{\"partition\":0,\"startOffset\":100000},{\"partition\":2,\"startOffset\":100000}]",
            description = "List of partition - offset mapping")
    private List<PartitionOffsetsDTO> partitionOffsets;

    @Override
    public String toString() {
        return "KafkaConsumerOffsetsDTO{" +
                "topicName='" + topicName + '\'' +
                ", maxBatchSize=" + maxBatchSizeCount +
                ", pollTimeOutMs=" + pollTimeOutMs +
                ", partitionOffsets=" + partitionOffsets +
                '}';
    }

    public String getTopicName() {
        return topicName;
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
    }

    public Integer getMaxBatchSizeCount() {
        return maxBatchSizeCount;
    }

    public void setMaxBatchSizeCount(Integer maxBatchSizeCount) {
        this.maxBatchSizeCount = maxBatchSizeCount;
    }

    public Integer getPollTimeOutMs() {
        return pollTimeOutMs;
    }

    public void setPollTimeOutMs(Integer pollTimeOutMs) {
        this.pollTimeOutMs = pollTimeOutMs;
    }

    public List<PartitionOffsetsDTO> getPartitionOffsets() {
        return partitionOffsets;
    }

    public void setPartitionOffsets(List<PartitionOffsetsDTO> partitionOffsets) {
        this.partitionOffsets = partitionOffsets;
    }
}
