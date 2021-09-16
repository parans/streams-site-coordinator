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
    private String partition;

    @NotNull(message = "PartitionOffsets->startOffset should not be null")
    @Schema(name = "startOffset",
            defaultValue = "-1",
            example = "1024",
            description = "The partition start offset for reading records." +
                    " A value of -1 means that the Consumer OR Site Coordinator" +
                    " should use the defaultStartOffset logic to determine the startOffset")
    private String startOffset;

    @Override
    public String toString() {
        return "PartitionOffsetsDTO{" +
                "partition=" + partition +
                ", startOffset=" + startOffset +
                '}';
    }

    public String getPartition() {
        return partition;
    }

    public void setPartition(String partition) {
        this.partition = partition;
    }

    public String getStartOffset() {
        return startOffset;
    }

    public void setStartOffset(String startOffset) {
        this.startOffset = startOffset;
    }
}
