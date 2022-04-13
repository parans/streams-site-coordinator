package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidWorkerStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.StreamMonitor;
import com.teradata.streams.sitecoordinator.services.WorkerManager;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;

@RestController
@RequestMapping(
        name = "IngestWorkerOps",
        value = "/api/v1/streams/{streamId}/workers/{workerId}",
        produces = MediaType.APPLICATION_JSON_VALUE,
        consumes = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Ingest worker Operations",
        description = "APIs used by ingest workers to coordinate work and lifecycle status with Site Coordinator " +
                "<br/><strong>Consumer - Streaming Ingest Workers</strong>")
public class WorkerActionController {

    @Autowired
    WorkerManager workerManager;

    @Autowired
    QGDataExportManager qgDataExportManager;
    
    @Autowired
    StreamMonitor streamMonitor;
    
    @Autowired
    StreamManager streamManager;

    Logger logger = LoggerFactory.getLogger(WorkerActionController.class);

    @GetMapping(value = "/config", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get worker config")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401", 
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<IngestWorkerAction> getConfig(
            @PathVariable String streamId,
            @PathVariable String workerId)
            throws InvalidConfigException {
        logger.debug("getConfig() streamId: {}, workerId: {}", streamId, workerId);
        Stream stream = streamMonitor.getStream(streamId);
        // Let StreamManager know about a new worker
        streamManager.onNewWorker(streamId, workerId);
        return new ResponseEntity<>(workerManager.fetchConfig(stream, workerId), HttpStatus.OK);
    }
    @PostMapping(value = "/actions", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "report status and get next set of actions")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401", 
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<IngestWorkerAction> getWork(
    		@PathVariable String streamId,
            @PathVariable String workerId,
            @Valid @RequestBody TaskRequestDTO taskRequestDTO)
            throws InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException, IngestExecutionException {
        logger.debug("getWork() streamId: {}, workerId: {}, taskRequestDTO: {}", streamId, workerId, taskRequestDTO);
    	Stream stream = streamMonitor.getStream(streamId);
        workerManager.reportStatus(stream, taskRequestDTO);
    	IngestWorkerAction actionList = workerManager.fetchActions(stream, workerId);
        return new ResponseEntity<>(actionList, HttpStatus.OK);
    }

    @PostMapping(value = "/tasks/{taskId}/consume-results", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "submit results of a previous consume task")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<Void> reportConsumeStatus(
            @PathVariable String workerId,
            @PathVariable String taskId,
            @Valid @RequestBody ConsumeTaskStatusDTO consumeTaskStatusDTO)
            throws InvalidStreamStateException, InvalidWorkerStateException, InvalidConfigException {
        logger.debug("reportConsumeStatus() - taskId: {}, workerId: {}, consumeTaskStatusDTO: {}", taskId, workerId, consumeTaskStatusDTO);
        Stream stream = streamMonitor.getStream(consumeTaskStatusDTO.getStreamId());
        StreamRuntimeError error = workerManager.reportConsumeStatus(stream, workerId,consumeTaskStatusDTO);
        // Let the Stream Manager handle any errors with this Stream
        if (error != null && error != StreamRuntimeError.NO_ERROR) {
            streamManager.handleStreamError(stream, error, consumeTaskStatusDTO.getConsumeError());
        }
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @PostMapping(value = "/ingest-results", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "submit results of a previous ingest to DB task")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<Void> reportIngestStatus(
            @PathVariable String workerId,
            @RequestBody IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO)
            throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException {
        logger.debug("reportIngestStatus() - status for workerId: {}, ingestTransferTaskStatusDTO: {}", workerId, ingestTransferTaskStatusDTO);
        qgDataExportManager.accumulateTransferResult(workerId,ingestTransferTaskStatusDTO);
        return new ResponseEntity<>(HttpStatus.OK);
    }
}
