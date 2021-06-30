package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.dto.stream.*;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.QGDataExportManager;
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
import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping(
        name = "QGMOps",
        value = "/api/v1/streams",
        produces = MediaType.APPLICATION_JSON_VALUE,
        consumes = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "QGM Operations", description = "APIs for orchestrating the data ingest requests between Ingest workers" +
        " and Query grid controller component." +
        "<br/><strong>Consumer: Query Grid Manager</strong>")
public class QGMOperationsController {

    Logger logger = LoggerFactory.getLogger(StreamController.class);

    @Autowired
    QGDataExportManager qgDataExportManager;

    @Operation(summary = "Commence Data Transfer")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    @PostMapping(value = "/{streamId}/ingest-task", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<QGTransferResponseDTO> commenceDataTransfer(
            @PathVariable String streamId,
            @Valid @RequestBody QGTransferRequestDTO qgTransferRequestDTO
    ) throws IngestExecutionException, InvalidStreamStateException, InvalidConfigException {
        logger.debug("commenceDataTransfer() - streamId: {}, qgTransferRequestDTO: {}", streamId, qgTransferRequestDTO);
        if (streamId.startsWith(StreamResource.ERROR_STREAM_PREFIX)) {
            streamId = streamId.substring(StreamResource.ERROR_STREAM_PREFIX.length());
            qgTransferRequestDTO.setErrorRecords(true);
            qgTransferRequestDTO.setStreamId(streamId);
        }
        QGTransferResponseDTO response = qgDataExportManager.executeTransferAndGetStatus(qgTransferRequestDTO);
        return new ResponseEntity<>(response, HttpStatus.OK);
    }

    @GetMapping(value = "/{streamId}/column-metadata", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get Column Metadata")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(responseCode = "401", description = "Unauthorized",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<List<ColumnMetadataDTO>> getColumnMetadata(
            @PathVariable String streamId) throws InvalidStreamStateException, InvalidConfigException {
        logger.debug("getColumnMetadata() - streamId: {}", streamId);
        boolean isErrorStream = false;
        if (streamId.startsWith(StreamResource.ERROR_STREAM_PREFIX)) {
            streamId = streamId.substring(StreamResource.ERROR_STREAM_PREFIX.length());
            isErrorStream = true;
        }
        List<ColumnMetadataDTO> columnMetadata = qgDataExportManager.getColumnMetadata(streamId, isErrorStream);
        return new ResponseEntity<>(columnMetadata, HttpStatus.OK);
    }

}