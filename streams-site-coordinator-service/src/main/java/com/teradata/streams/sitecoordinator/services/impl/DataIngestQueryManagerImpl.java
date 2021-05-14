package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Collectors;

@Service("dataIngestQueryManager")
public class DataIngestQueryManagerImpl extends AbstractIngestQueryManagerImpl {
    private static final Logger logger = LoggerFactory.getLogger(DataIngestQueryManagerImpl.class);

    protected int executeIngest(Stream stream, Connection connection) throws InvalidConnectionStateException, IngestExecutionException {

        String streamId = stream.getId();

        logger.info("executeIngest() Begin - streamId: {}", streamId);
        // Create Query
        String databaseName = stream.getTargetTableConf().getDatabaseName();
        String tableName = stream.getTargetTableConf().getTableName();
        List<String> columnNames = stream
                .getShreddingConfig()
                .getTransformationRules()
                .stream()
                .map(RecordFieldTranslationRuleDTO::getTargetColumn)
                .collect(Collectors.toList());
        String query = generateInsertSelectSQL(
                stream.getTargetTableConf().getDatabaseName(),
                stream.getTargetTableConf().getTableName(),
                streamId,
                columnNames);

        if(connection == null){
            throw new InvalidConnectionStateException( "Connection parameter is null");
        }
        // Execute Update
        try(PreparedStatement preparedStatement  = connection.prepareStatement(query)) {
            // Blocking update - waits for all the ingest sequence to complete via QG - site coordinator - workers
            logger.info("executeIngest() -> preparedStatement.executeUpdate()..");
            int rowsUpdated = preparedStatement.executeUpdate();
            logger.info("executeIngest() -> preparedStatement.executeUpdate() Records imported into table: {}.{},  count: {}", databaseName, tableName, rowsUpdated);
            return rowsUpdated;
        } catch (SQLException sqlException) {
            throw new IngestExecutionException(String.format("Failed to execute Ingest - INSERT SELECT errorCode: %s, sqlState: %s",
                    sqlException.getErrorCode(),sqlException.getSQLState()), sqlException);
        }
    }

    @Override
    protected void updateSteamIngestStatus(String streamId, final int ingestedCount, StreamRuntimeError streamRuntimeError) throws InvalidConfigException {
        streamManager.updateIngestStatus(streamId, ingestedCount, 0, streamRuntimeError);
    }
}
