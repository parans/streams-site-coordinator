package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.Map;

// @TODO Convert properties to explicit attributes [https://jira.td.teradata.com/jira/browse/STREAMING-247]
@Schema(
        name = "TeradataConnectionConf",
        description = "Configuration Parameters to establish connection with Teradata database instance")
public class TeradataConnectionConfDTO {
    @NotBlank(message = "TeradataConnectionConf->systemName should not be blank")
    @Schema(name = "systemName",
            example = "DevTestDb",
            description = "Teradata DB System Name")
    private String systemName;

    @NotBlank(message = "TeradataConnectionConf->host should not be blank")
    @Schema(name = "host",
            example = "sdt39123.labs.teradata.com",
            description = "DB Hostname/IP Address")
    private String host;

    @Schema(name = "port",
            example = "1025",
            description = "DB Port default 1025")
    private String port;

    @NotBlank(message = "TeradataConnectionConf->logmech should not be blank")
    @Schema(name = "logmech",
            example = "TD2",
            description = "DB Authentication mechanism")
    private String logmech;

    @Override
    public String toString() {
        return "TeradataConnectionConfDTO{" +
                "systemName='" + systemName + '\'' +
                ", host='" + host + '\'' +
                ", port='" + port + '\'' +
                ", logmech='" + logmech + '\'' +
                ", username='" + username + '\'' +
                ", extraConnectionProperties=" + extraConnectionProperties +
                '}';
    }

    @Schema(name = "username",
            example = "user1",
            description = "DB Username")
    private String username;

    @Schema(name = "password",
            example = "expired",
            description = "DB Password")
    private String password;

    @Schema(name = "extraConnectionProperties",
            example = "{}",
            description = "Additional connection Properties")
    private Map<String, String> extraConnectionProperties;

    public String getSystemName() {
        return systemName;
    }

    public void setSystemName(String systemName) {
        this.systemName = systemName;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public String getPort() {
        return port;
    }

    public void setPort(String port) {
        this.port = port;
    }

    public String getLogmech() {
        return logmech;
    }

    public void setLogmech(String logmech) {
        this.logmech = logmech;
    }

    public String getUsername() {
        return username;
    }

    public void setUsername(String username) {
        this.username = username;
    }

    public String getPassword() {
        return password;
    }

    public void setPassword(String password) {
        this.password = password;
    }

    public Map<String, String> getExtraConnectionProperties() {
        return extraConnectionProperties;
    }

    public void setExtraConnectionProperties(Map<String, String> extraConnectionProperties) {
        this.extraConnectionProperties = extraConnectionProperties;
    }
}