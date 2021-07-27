package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;
import java.util.Map;

@Schema(
        name = "KinesesConsumerConfig",
        description = "@TBD Configuration shard , offset map")
public class KinesisConsumerConfigDTO {
    @NotNull(message = "KinesesConsumerOffsets->shardOffsets should not be null")
    @Schema(name = "shardOffsets",
            example = "{\"0\":\"100000\",\"1\":\"100000\",\"2\":\"0\"}",
            description = "Shard and readOffset map")
    private Map<String, Long> shardOffsets;

    public void setShardOffsets(Map<String, Long> shardOffsets) {
        this.shardOffsets = shardOffsets;
    }
    
    public Map<String, Long> getShardOffsets() {
        return shardOffsets;
    }

}
