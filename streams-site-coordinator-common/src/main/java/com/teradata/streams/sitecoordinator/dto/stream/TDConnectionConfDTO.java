package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.Map;

// @TODO Convert properties to explicit attributes [https://jira.td.teradata.com/jira/browse/STREAMING-247]
@Schema(
        name = "TDConnectionConf",
        description = "Configuration Parameters to establish connection with TD")
public class TDConnectionConfDTO {
    @NotBlank(message = "TDConnectionConf->systemName should not be blank")
    @Schema(name = "systemName",
            example = "DevTestDb",
            description = "Human Friendly Name to identify Teradata Database")
    private String systemName;

    @NotNull(message = "TDConnectionConf->properties should not be null")
    @Schema(name = "properties",
            example = "{\"host\": \"sdt39123.labs.teradata.com\",    \"logmech\": \"TD2\",     \"username\": \"user1\",     \"password\": \"expired\"}",
            description = "Connection Properties")
    private Map<String, String> properties;

    public String getSystemName() {
        return systemName;
    }

    public void setSystemName(String systemName) {
        this.systemName = systemName;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public void setProperties(Map<String, String> properties) {
        this.properties = properties;
    }
}
