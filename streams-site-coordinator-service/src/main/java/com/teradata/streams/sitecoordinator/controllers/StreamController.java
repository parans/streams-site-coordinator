package com.teradata.streams.sitecoordinator.controllers;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.teradata.streams.api.common.external.annotations.IsStreamServiceUser;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorDefinitionDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.ErrorAggregatorService;
import com.teradata.streams.sitecoordinator.services.MetricService;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.autoscaler.EventStore;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import java.util.List;

@RestController
@RequestMapping(
        name = "StreamOps",
        value = "/api/v1/streams",
        produces = MediaType.APPLICATION_JSON_VALUE,
        consumes = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Control Plane Operations", description = "APIs to manage stream lifecycle." +
        "<br/><strong>Consumer: Control Plane</strong>")
public class StreamController {

    private static final Logger logger = LoggerFactory.getLogger(StreamController.class);

    @Autowired
    private StreamManager streamManager;
    
    @Autowired
    private MetricService metricService;

    @Autowired
    private ErrorAggregatorService errorAggregatorService;

    @IsStreamServiceUser
    @Operation(summary = "Get Stream Status", security = @SecurityRequirement(name =
            ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(description = "Get stream status", responseCode = "202"),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
    })
    @GetMapping(value = "/status", consumes = MediaType.ALL_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<List<GetStreamStatusDTO>> getStreams() {
        // use built in logging interceptor from spring
        logger.info("getStreams()");

        List<GetStreamStatusDTO> streamStatusDTOS = streamManager.getStreams();
        return new ResponseEntity<>(streamStatusDTOS, HttpStatus.OK);
    }

    @IsStreamServiceUser
    @Operation(summary = "Start Stream", security = @SecurityRequirement(name = ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(responseCode = "202", description = "Start stream operation accepted"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "400", description = "invalid request parameters",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/start", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<StreamStatusDTO> startStream(
            @Valid @RequestBody StartStreamRequestDTO startStreamRequestDTO
    ) {
        logger.info("startStream() startStreamRequestDTO: {}" , startStreamRequestDTO);

        streamManager.startStream(startStreamRequestDTO);
        return new ResponseEntity<>(new StreamStatusDTO() {{
            setStreamId(startStreamRequestDTO.getStreamId());
            setTaskId(startStreamRequestDTO.getTaskId());
            setStatus(STATUS.STARTING);
        }}, HttpStatus.ACCEPTED);
    }

    @IsStreamServiceUser
    @Operation(summary = "Stop Stream", security = @SecurityRequirement(name = ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Successfully Updated Stream"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/{streamId}/stop", consumes = MediaType.ALL_VALUE)
    public ResponseEntity<Void> stopStream(
            @PathVariable String streamId
    ) throws InvalidConfigException {
        logger.info("stopStream() streamId: {}", streamId);
        streamManager.stopStream(streamId);
        return new ResponseEntity<>(HttpStatus.NO_CONTENT);
    }

    @PostMapping(value = "/{streamId}/errors", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "report streaming errors")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    private ResponseEntity<Void> reportStreamErrors(
            @PathVariable String streamId,
            @Valid @RequestBody List<ErrorDefinitionDTO> errorDefinitionList) {
        errorAggregatorService.reportError(streamId, errorDefinitionList);
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @PostMapping(value = "/metrics", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "report metrics")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<Void> postStreamMetrics(
            @Valid @RequestBody MetricEventDto metricEventDto) {

        metricService.postMetric(metricEventDto);
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @Operation(summary = "Configure Streams")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(description = "invalid request parameters", responseCode = "400", content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401", content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "404", content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/configure", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Void> configureStreams(
            @RequestBody StreamingConfigDTO streamingConfigDTO
    ) {
        logger.info("configureStreams() streamingConfigDTO: {}" , streamingConfigDTO);
        streamManager.configureStreams(streamingConfigDTO);
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @Operation(summary = "Get Performance Data")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(description = "invalid request parameters", responseCode = "400", content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401", content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "404", content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @GetMapping(value = "/perfdata", consumes = MediaType.ALL_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Void> getPerfData() throws JsonProcessingException {
        logger.info("getPerfData()");   // TODO: remove this entire endpoint (see STREAMING-2805 for details)
        String data = EventStore.get().dump();
        return new ResponseEntity(data, HttpStatus.OK);
    }
}
