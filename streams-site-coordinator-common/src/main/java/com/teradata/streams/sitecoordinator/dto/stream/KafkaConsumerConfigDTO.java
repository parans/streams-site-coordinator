package com.teradata.streams.sitecoordinator.dto.stream;

import com.fasterxml.jackson.annotation.JsonFormat;
import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Schema(
        name = "KafkaConsumerConfig",
        description = "Configuration with kafka topic name, default begin offset and optional map <partition id, partition start offset>")
public class KafkaConsumerConfigDTO {
    public enum DefaultStartOffset {earliest, latest, at_timestamp}

    @NotBlank(message = "KafkaConsumerConfig->topicName should not be blank")
    @Schema(name = "topicName",
            example = "arrivals.topic",
            description = "Qualified topic name")
    private String topicName;

    @Schema(name = "defaultStartOffset",
            example = "latest",
            description = "Indicator for Consumer to compute a start read offset if the partitionOffsets is not provided")
    private DefaultStartOffset defaultStartOffset;

    @Schema(name = "partitionOffsets",
            example = "[{\"partition\":\"0\",\"startOffset\":\"100000\"},{\"partition\":\"1\",\"startOffset\":\"100000\"}]",
            description = "List of partition - offset mapping")
    private List<PartitionOffsetsDTO> partitionOffsets;

    @Schema(name = "maxBatchSize",
            example = "4096",
            description = "Max size of the batch of records to read from Kafka in a single poll call")
    private Integer maxBatchSize;

    @Schema(name = "pollTimeOutMs",
            example = "500",
            description = "Polling timeout in milliseconds")
    private Integer pollTimeOutMs;

    @Schema(name = "earliestOffsetTimestamp",
            example = "2021-03-05T16:46:35.176Z",
            description = "(RFC 3339 Date Format) WHEN partition offsets are absent OR value of a partition  offset is -1 AND defaultStartOffset is at_timestamp use this timestamp to locate the begin offset in partition")
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss")
    private Date earliestOffsetTimestamp;

    public String getTopicName() {
        return topicName;
    }

    public void setTopicName(String topicName) {
        this.topicName = topicName;
    }

    public DefaultStartOffset getDefaultStartOffset() {
        return defaultStartOffset;
    }

    public void setDefaultStartOffset(DefaultStartOffset defaultStartOffset) {
        this.defaultStartOffset = defaultStartOffset;
    }

    public List<PartitionOffsetsDTO> getPartitionOffsets() {
        return partitionOffsets;
    }

    public void setPartitionOffsets(List<PartitionOffsetsDTO> partitionOffsets) {
        this.partitionOffsets = partitionOffsets;
    }

    public Integer getMaxBatchSize() {
        return maxBatchSize;
    }

    public void setMaxBatchSize(Integer maxBatchSize) {
        this.maxBatchSize = maxBatchSize;
    }

    public Integer getPollTimeOutMs() {
        return pollTimeOutMs;
    }

    public void setPollTimeOutMs(Integer pollTimeOutMs) {
        this.pollTimeOutMs = pollTimeOutMs;
    }

    public Date getEarliestOffsetTimestamp() {
        return earliestOffsetTimestamp;
    }

    public void setEarliestOffsetTimestamp(Date earliestOffsetTimestamp) {
        this.earliestOffsetTimestamp = earliestOffsetTimestamp;
    }

    public Map<String, PartitionOffsetsDTO> convertPartitionOffsetsToHashmap() {
        return partitionOffsets != null ?
                partitionOffsets
                        .stream()
                        .collect(Collectors.toMap(
                                PartitionOffsetsDTO::getPartition,
                                e -> e
                        ))
                : new HashMap<>();
    }

    @Override
    public String toString() {
        return "KafkaConsumerConfigDTO{" +
                "topicName='" + topicName + '\'' +
                ", defaultStartOffset=" + defaultStartOffset +
                ", partitionOffsets=" + partitionOffsets +
                ", maxBatchSize=" + maxBatchSize +
                ", pollTimeOutMs=" + pollTimeOutMs +
                ", earliestOffsetTimestamp=" + earliestOffsetTimestamp +
                '}';
    }
}
