package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import java.util.HashMap;
import java.util.Map;

@Schema(
        name = "StreamingConfig",
        description = "Request for a set of streams to change their configurations")
public class StreamingConfigDTO {

    @NotBlank(message = "scaler is a required field")
    @Schema(name        = "scaler",
            description = "Identificator of the component issuing the configuration change",
            example     = "throughput v1.7")
    private String scalerID;

    @Schema(name = "configuration",
            description = "Indication of the scaler's configuration",
            example = "implementation (of a scaler) dependent, may include the info used to initialize the scaler")
    private String configuration;

    @Schema(name = "tracker",
            description = "Indication of the configuration's change",
            example = "abcdeefgh")
    private String tracker;

    @NotBlank(message = "streams is a required field")
    @Schema(name = "streams",
            description = "Collection of requests for streams' configuration changes")
    private Map<String, StreamConfigChangeRequestDTO> streams;

    public String getScalerID() {
        return scalerID;
    }

    public void setScalerID(String scalerID) {
        this.scalerID = scalerID;
    }

    public String getConfiguration() {
        return configuration;
    }

    public void setConfiguration(String configuration) {
        this.configuration = configuration;
    }

    public String getTracker() {
        return tracker;
    }

    public void setTracker(String tracker) {
        this.tracker = tracker;
    }

    public Map<String, StreamConfigChangeRequestDTO> getStreams() {
        return streams;
    }

    public void setStreams(Map<String, StreamConfigChangeRequestDTO> streams) {
        this.streams = streams;
    }

    public void addStream(String streamId, StreamConfigChangeRequestDTO request) {
        if (this.streams == null) {
            this.streams = new HashMap<>();
        }
        this.streams.put(streamId, request);
    }

    @Override
    public String toString() {
        return "StreamingConfigDTO{" +
                "scaler='" + scalerID + '\'' +
                ", configuration='" + configuration + '\'' +
                ", tracker='" + tracker + '\'' +
                ", streams=" + streams +
                '}';
    }
}
