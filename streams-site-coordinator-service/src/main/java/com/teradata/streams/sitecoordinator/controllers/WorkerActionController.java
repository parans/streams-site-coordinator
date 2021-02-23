package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorDefinitionDTO;
import com.teradata.streams.sitecoordinator.dto.worker.IngestTransferTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskResponseDTO;
import com.teradata.streams.sitecoordinator.services.ErrorAggregatorService;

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

import java.util.List;

import javax.validation.Valid;

@RestController
@RequestMapping(
        name = "IngestWorkerOps",
        value = "/api/v1/workers/{workerId}",
        produces = MediaType.APPLICATION_JSON_VALUE,
        consumes = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Ingest worker Operations",
        description = "APIs used by ingest workers to coordinate work and lifecycle status with Site Coordinator " +
                "<br/><strong>Consumer - Streaming Ingest Workers</strong>")
public class WorkerActionController {

    Logger logger = LoggerFactory.getLogger(WorkerActionController.class);
    
    @PostMapping(value = "/tasks", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "report status and get next set of tasks")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    private ResponseEntity<TaskResponseDTO> getWork(
            @PathVariable String workerId,
            @Valid @RequestBody TaskRequestDTO taskRequestDTO) {
        TaskResponseDTO taskResponseDTO = new TaskResponseDTO();
        return new ResponseEntity<>(taskResponseDTO, HttpStatus.OK);
    }

    @PostMapping(value = "/tasks/{taskId}/consume-results", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "submit results of a previous consume task")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    private ResponseEntity<Void> reportConsumeStatus(
            @PathVariable String workerId,
            @PathVariable String taskId,
            @Valid @RequestBody ConsumeTaskStatusDTO consumeTaskStatusDTO) {
        return new ResponseEntity<>(HttpStatus.OK);
    }

    @PostMapping(value = "/tasks/{taskId}/ingest-results", consumes = MediaType.APPLICATION_JSON_VALUE)
    @Operation(summary = "submit results of a previous ingest to DB task")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    private ResponseEntity<Void> reportIngestStatus(
            @PathVariable String workerId,
            @PathVariable String taskId,
            @Valid @RequestBody IngestTransferTaskStatusDTO ingestTransferTaskStatusDTO) {
        return new ResponseEntity<>(HttpStatus.OK);
    }
}
