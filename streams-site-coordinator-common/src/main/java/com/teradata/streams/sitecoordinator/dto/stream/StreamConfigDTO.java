package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;

@Schema(
        name = "StreamConfig",
        description = "Stream Specs")
public class StreamConfigDTO {
    @NotBlank
    @Schema(example = "td_internal.aws_east_02",
            description = "Site ID")
    private String ownerSiteId;

    @NotBlank
    @Schema(example = "stream_orderprocessing_new_orders",
            description = "Unique Stream Configuration")
    private String name;

    @NotNull
    @Schema(example = "{\n    \"kafka.topic\": \"concert.streams\",\n    \"kafka.servers\": \"172.9.0.3:9092\",\n    \"td_system\": \"sqle_03 etc..\"\n}",
            description = "Stream source and destination configs (@WIP)")
    private Map<String, String> config;

    public String getOwnerSiteId() {
        return ownerSiteId;
    }

    public void setOwnerSiteId(String ownerSiteId) {
        this.ownerSiteId = ownerSiteId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Map<String, String> getConfig() {
        return config;
    }

    public void setConfig(Map<String, String> config) {
        this.config = config;
    }
}
