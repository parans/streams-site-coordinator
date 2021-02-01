package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.QGTransferResponseDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TableColumnDTO;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import javax.validation.Valid;
import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping(
        name = "Stream",
        value = "/api/v1/streams/{streamId}",
        produces = MediaType.APPLICATION_JSON_VALUE,
        consumes = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Operations - Streams", description = "Mange Stream definition <strong>Target Consumers: Streams Control Plane, QGM</strong>")
public class StreamController {

    Logger logger = LoggerFactory.getLogger(StreamController.class);

    @Operation(summary = "Start Stream")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Successfully Updated Stream"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/start", consumes = MediaType.ALL_VALUE)
    private ResponseEntity<StreamConfigDTO> startStream(
            @PathVariable String streamId,
            @Valid @RequestBody StreamConfigDTO streamConfigDTO
    ) {
        logger.info("Request received to start StreamDTO " + streamConfigDTO);
        return new ResponseEntity<>(streamConfigDTO, HttpStatus.NO_CONTENT);
    }


    @Operation(summary = "Stop Stream")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Successfully Updated Stream"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/stop", consumes = MediaType.ALL_VALUE)
    private ResponseEntity<Void> stopStream(
            @PathVariable String streamId
    ) {
        logger.info("Request received to stop streamId " + streamId);
        return new ResponseEntity<>(HttpStatus.NO_CONTENT);
    }

    @Operation(summary = "Commence Data Transfer")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/ingest-task", consumes = MediaType.APPLICATION_JSON_VALUE)
    private ResponseEntity<QGTransferResponseDTO> commenceDataTransfer(
            @PathVariable String streamId,
            @Valid @RequestBody QGTransferRequestDTO qgTransferRequestDTO
    ) {
        logger.info("Request received to transfer records to SQLE " + qgTransferRequestDTO);
        return new ResponseEntity<>(new QGTransferResponseDTO(), HttpStatus.NO_CONTENT);
    }

    @GetMapping(value = "/column-metadata", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get Column Metadata")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    private ResponseEntity<List<TableColumnDTO>> getColumnMetadata(
            @PathVariable String streamId) {
        return new ResponseEntity<>(new ArrayList<TableColumnDTO>() {{
            add(new TableColumnDTO());
            add(new TableColumnDTO());
            add(new TableColumnDTO());
        }}, HttpStatus.OK);
    }

}