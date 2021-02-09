package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;

@Schema(
        name = "PartitionOffsets",
        description = "partition - offset mapping entry")
public class PartitionOffsetsDTO {
    @NotNull(message = "PartitionOffsets->partition should not be null")
    @Schema(name = "partition",
            example = "0",
            description = "Kafka Partition Id")
    private Integer partition;

    @NotNull(message = "PartitionOffsets->startOffset should not be null")
    @Schema(name = "startOffset",
            example = "1024",
            description = "The partition start offset for reading records")
    private Long startOffset;

    @Override
    public String toString() {
        return "PartitionOffsetsDTO{" +
                "partition=" + partition +
                ", startOffset=" + startOffset +
                '}';
    }

    public Integer getPartition() {
        return partition;
    }

    public void setPartition(Integer partition) {
        this.partition = partition;
    }

    public Long getStartOffset() {
        return startOffset;
    }

    public void setStartOffset(Long startOffset) {
        this.startOffset = startOffset;
    }
}
