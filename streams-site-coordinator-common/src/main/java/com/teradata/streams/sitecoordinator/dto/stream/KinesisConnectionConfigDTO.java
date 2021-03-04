package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;
// @TODO Convert properties to explicit attributes [https://jira.td.teradata.com/jira/browse/STREAMING-247]
//
@Schema(
        name = "KinesisConnectionConfig",
        description = "@TBD Configuration Parameters to establish connection with Kinesis")
public class KinesisConnectionConfigDTO {

    @NotNull(message = "KinesisConnectionConfig->properties should not be null")
    @Schema(name = "properties",
            example = "{\"region\":\"us-west\"}",
            description = "Connection Properties")
    private Map<String, String> properties;

    public Map<String, String> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }
}
