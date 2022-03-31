package com.teradata.streams.sitecoordinator.controllers;

import com.fasterxml.jackson.core.type.TypeReference;
import com.teradata.streams.api.common.external.annotations.IsStreamServiceUser;
import com.teradata.streams.api.common.external.credentials.details.TdDatabaseCredentialDetailsDto;
import com.teradata.streams.common.dto.ErrorDTO;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.util.HeaderUtil;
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
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI;
import static com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH;

@RestController
@RequestMapping(
        name = "SystemOps",
        value = "/api/v1/systems",
        consumes = MediaType.APPLICATION_JSON_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE)
@Tag(name = "Control Plane Operations", description = "APIs to get system details" +
        "<br/><strong>Consumer: Control Plane</strong>")
public class SystemController {
    private static final Logger logger = LoggerFactory.getLogger(SystemController.class);

    @Autowired
    private SystemMetadataService systemMetadataService;

    @IsStreamServiceUser
    @GetMapping(value = "/event-streaming-system/topics", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get all topics from a streaming event system",
            security = @SecurityRequirement(name = ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(description = "Successfully returned topics", responseCode = "200"),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Not Found", responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })

    public ResponseEntity<List<String>> getTopics(
            @RequestHeader("X-Auth-Credentials") String base64EncodedAuthCredentialsJson,
            @RequestParam(value = "type", required = false) String type,
            @RequestParam(value = "bootstrap_servers", required = false) String bootstrapServers,
            @RequestParam(value = "region", required = false) String region,
            @RequestParam(value = "system_name", required = false) String systemName) throws InvalidConfigException,
            IOException {
        logger.info("Received request from management plane to get topics");

        Map<String, String> queryParamsMap = new HashMap<>();
        queryParamsMap.put(ServiceConstants.BOOTSTRAP_SERVERS, bootstrapServers);
        queryParamsMap.put(ServiceConstants.REGION, region);
        queryParamsMap.put(ServiceConstants.SYSTEM_NAME, systemName);
        queryParamsMap.put(ServiceConstants.TYPE, type);

        List<String> topics = systemMetadataService.getTopics(base64EncodedAuthCredentialsJson, queryParamsMap);

        logger.info("Topic List sent from SC to management plane");
        return new ResponseEntity<>(topics, HttpStatus.OK);
    }

    @IsStreamServiceUser
    @GetMapping(value = "/sql-engine/databases/{database_name}/tables", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get all tables in a Teradata SQLE database",
            security = @SecurityRequirement(name = ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(responseCode = "404",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class))),
    })
    public ResponseEntity<List<String>> getTables(
            @RequestHeader("X-Auth-Credentials") String base64EncodedAuthCredentialsJson,
            @RequestParam("server") String server,
            @RequestParam("port") String port,
            @PathVariable("database_name") String databaseName) {

        logger.info("getTables() databaseName: {}", databaseName);

        TdDatabaseCredentialDetailsDto tdDbCredentials = HeaderUtil.deserializeXAuthCredentialsHeader(base64EncodedAuthCredentialsJson,
                new TypeReference<TdDatabaseCredentialDetailsDto>() {});

        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost(server);
        teradataConnectionConfDTO.setPort(port);
        teradataConnectionConfDTO.setUsername(tdDbCredentials.getUserName());
        teradataConnectionConfDTO.setPassword(tdDbCredentials.getPassword());
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setExtraConnectionProperties(new HashMap<>());

        List<TeradataSQLEConstants.TableKind> tableKinds =
                List.of(TABLE_WITH_NO_PARTITION_OR_PI, TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                databaseName, TeradataSQLEConstants.AccessRight.INSERT, tableKinds);
        logger.info("getTables() sent list of tables in the response");

        return new ResponseEntity<>(tables, HttpStatus.OK);
    }

    @IsStreamServiceUser
    @GetMapping(value = "/sql-engine/databases", consumes = MediaType.ALL_VALUE)
    @Operation(summary = "Get all databases from target system",
            security = @SecurityRequirement(name = ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME))
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200"),
            @ApiResponse(description = "Unauthorized", responseCode = "401",
                    content = @Content(schema = @Schema(implementation = ErrorDTO.class)))
    })
    public ResponseEntity<List<String>> getDatabases(
            @RequestHeader("X-Auth-Credentials") String base64EncodedAuthCredentialsJson,
            @RequestParam("server") String server,
            @RequestParam("port")  String port) {
        logger.info("getDatabases() server: {}, port: {}", server, port);

        TdDatabaseCredentialDetailsDto tdDbCredentials = HeaderUtil.deserializeXAuthCredentialsHeader(base64EncodedAuthCredentialsJson,
                new TypeReference<TdDatabaseCredentialDetailsDto>() {});
        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost(server);
        teradataConnectionConfDTO.setPort(port);
        teradataConnectionConfDTO.setUsername(tdDbCredentials.getUserName());
        teradataConnectionConfDTO.setPassword(tdDbCredentials.getPassword());
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setExtraConnectionProperties(new HashMap<>());

        List<String> databases = systemMetadataService.getSqleDatabases(teradataConnectionConfDTO);

        return new ResponseEntity<>(databases, HttpStatus.OK);
    }

}
