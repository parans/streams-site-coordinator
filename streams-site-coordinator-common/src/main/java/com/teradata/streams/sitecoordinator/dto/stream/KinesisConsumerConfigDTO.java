package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Schema(
        name = "KinesisConsumerConfig",
        description = "Configuration with kinesis stream name, shard iterator type and optional map <partition - offset>")
public class KinesisConsumerConfigDTO {

    public enum ShardIteratorType {TRIM_HORIZON, LATEST, AT_TIMESTAMP}

    @NotBlank(message = "streamName is a required field")
    @Schema(name = "streamName",
            description = "The name of the Amazon Kinesis data stream",
            example = "location")
    private String streamName;

    @NotNull(message = "shardIteratorType is a required field")
    @Schema(name = "shardIteratorType",
            description = "Determines how the shard iterator is used to start reading data records from the shard",
            example = "TRIM_HORIZON")
    private ShardIteratorType shardIteratorType;

    @Schema(name = "shardSequenceNumbers",
            description = "List of partition - offset mapping",
            example = "[{\"partition\":\"shardId-000000000001\"," +
                    "\"startOffset\":\"49621423430351105120662737130432562947690576922267353122\"}" +
                    ",{\"partition\":\"shardId-000000000002\"," + "\"startOffset" +
                    "\":\"49621423430351105120662737130432562947690576922267353122\"}]")
    private List<PartitionOffsetsDTO> shardSequenceNumbers;

    @Schema(name = "sequenceTimestamp",
            description = "The time stamp of the data record from which to start reading. Used with shard iterator " +
                    "type AT_TIMESTAMP. A time stamp is the Unix epoch date with precision in milliseconds",
            example = "2016-04-04T19:58:46.480Z")
    private Instant sequenceTimestamp;

    @Schema(name = "maxRecordsPerRead",
            description = "Max number of records to fetch in single GetRecords operation",
            example = "1000")
    private Integer maxRecordsPerRead;

    @Schema(name = "maxReadsPerSecond",
            description = "Max number of times GetRecords operation should be executed in one second",
            example = "2")
    private Integer maxReadsPerSecond;

    @Override
    public String toString() {
        return "KinesisConsumerConfigDTO{" +
                "streamName='" + streamName + '\'' +
                ", shardIteratorType=" + shardIteratorType +
                ", shardSequenceNumbers=" + shardSequenceNumbers +
                ", sequenceTimestamp=" + sequenceTimestamp +
                ", maxRecordsPerRead=" + maxRecordsPerRead +
                ", maxReadsPerSecond=" + maxReadsPerSecond +
                '}';
    }

    public String getStreamName() {
        return streamName;
    }

    public void setStreamName(String streamName) {
        this.streamName = streamName;
    }

    public ShardIteratorType getShardIteratorType() {
        return shardIteratorType;
    }

    public void setShardIteratorType(
            ShardIteratorType shardIteratorType) {
        this.shardIteratorType = shardIteratorType;
    }

    public List<PartitionOffsetsDTO> getShardSequenceNumbers() {
        return shardSequenceNumbers;
    }

    public void setShardSequenceNumbers(
            List<PartitionOffsetsDTO> shardSequenceNumbers) {
        this.shardSequenceNumbers = shardSequenceNumbers;
    }

    public Instant getSequenceTimestamp() {
        return sequenceTimestamp;
    }

    public void setSequenceTimestamp(Instant sequenceTimestamp) {
        this.sequenceTimestamp = sequenceTimestamp;
    }

    public Map<String, PartitionOffsetsDTO> convertShardSequenceNumbersToHashmap() {
        return shardSequenceNumbers != null ?
                                shardSequenceNumbers
                                .stream()
                                .collect(Collectors.toMap(
                                        PartitionOffsetsDTO::getPartition,
                                        e -> e
                                ))
                        : new HashMap<>();
    }

    public Integer getMaxRecordsPerRead() {
        return maxRecordsPerRead;
    }

    public void setMaxRecordsPerRead(Integer maxRecordsPerRead) {
        this.maxRecordsPerRead = maxRecordsPerRead;
    }

    public Integer getMaxReadsPerSecond() {
        return maxReadsPerSecond;
    }

    public void setMaxReadsPerSecond(Integer maxReadsPerSecond) {
        this.maxReadsPerSecond = maxReadsPerSecond;
    }
}
