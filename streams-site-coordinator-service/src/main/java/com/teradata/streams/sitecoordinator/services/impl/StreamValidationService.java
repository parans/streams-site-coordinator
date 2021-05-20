package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class StreamValidationService {
    private static final Logger logger = LoggerFactory.getLogger(StreamValidationService.class);

    private static final Set<String> SQL_TYPES_WITH_VAR_LENGTH = new HashSet<>(
            Arrays.asList("VARCHAR","LONGVARCHAR","VARBINARY","LONGVARBINARY"));
    
    private static final Set<String> SQL_TYPES_WITH_PRECISION_SCALE = new HashSet<>(
        Arrays.asList("DECIMAL","DEC","NUMERIC","NUMBER"));

    @Autowired
    private DBConnectionPool databaseConnectionPool;
    @Autowired
    private KafkaLookupService kafkaLookupService;

    /**
     * Get the validation rules for error table columns.
     * Example SQL for creating an Error Records table is
     * <pre>CREATE TABLE EVENTS_ERROR_TABLE (
     *     RecordTimestamp TIMESTAMP,
     *     Contents BLOB,
     *     Topic VARCHAR(36),
     *     Partition VARCHAR(16),
     *     Offset VARCHAR(36),
     *     SystemId VARCHAR(64),
     *     ErrorType VARCHAR(64),
     *     ErrorMessage VARCHAR(255),
     *     BatchId VARCHAR(36) )
     * </pre>
     * @return rules list for error table
     */
    private static List<RecordFieldTranslationRuleDTO> getErrorTableColumnMappingConfig() {
        List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = new ArrayList<>();
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("RecordTimestamp", "TIMESTAMP", true,
                0));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("Contents", "BLOB", true, 0));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("Topic", "VARCHAR", true, 36));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("Partition", "VARCHAR", true, 16));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("Offset", "VARCHAR", true, 36));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("SystemId", "VARCHAR", true, 64));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("ErrorType", "VARCHAR", true, 64));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("ErrorMessage", "VARCHAR", true, 255));
        recordFieldTranslationRuleDTOList.add(new RecordFieldTranslationRuleDTO("BatchId", "VARCHAR", true, 36));
        return recordFieldTranslationRuleDTOList;
    }

    /**
     * @param stream    Stream
     * @param tableName table Name for getting the column metadata
     * @return List of DBTableColumnMetadata from querying DB Table
     * @throws InvalidConfigException if unable to connect or table does not exist
     */
    public List<DBTableColumnMetadata> getTableColumnMetadata(Stream stream, String tableName) throws InvalidConfigException {
        String databaseName = stream.getTargetTableConf().getDatabaseName();
        ResultSetMetaData rsMetadata;
        List<DBTableColumnMetadata> tableColumnInfo = new ArrayList<>();
        // @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-248] Revisit the logic to lookup the Table Columns
        String query = String.format("Select * from %s.%s", databaseName, tableName);
        logger.info("Fetching result set for Query Select * from {}.{}", databaseName, tableName);
        try (Connection connection = databaseConnectionPool.getFreshJDBCConnection(stream.getId(),
                stream.getDatabaseConnectionConf());
             PreparedStatement preparedStatement = connection.prepareStatement(query)
        ) {
            preparedStatement.setMaxRows(0);
            try (ResultSet rs = preparedStatement.executeQuery()) {
                rs.next();
                // Get Resultset metadata to get Column definitions
                rsMetadata = rs.getMetaData();
                logger.info("Got result set with column count {}", rsMetadata.getColumnCount());
                for (int i = 1; i <= rsMetadata.getColumnCount(); i++) {
                    String columnName = rsMetadata.getColumnName(i);
                    String columnSQLType = rsMetadata.getColumnTypeName(i);
                    int columnSQLTypeCode = rsMetadata.getColumnType(i);
                    int columnPrecision = rsMetadata.getPrecision(i);
                    int columnLength = SQL_TYPES_WITH_VAR_LENGTH.contains(columnSQLType) ? columnPrecision : 0;
                    int columnScale = rsMetadata.getScale(i);
                    boolean isNullable = rsMetadata.isNullable(i) == ResultSetMetaData.columnNullable;
                    tableColumnInfo.add(
                            new DBTableColumnMetadata(
                                    columnName,
                                    columnSQLType,
                                    columnSQLTypeCode,
                                    isNullable,
                                    columnPrecision,
                                    columnScale,
                                    columnLength
                            ));
                }
            } catch (SQLException sqlException) {
                throw new InvalidConfigException(String.format("Failed to read column metadata for table from %s.%s", databaseName, tableName),
                        sqlException);
            }
        } catch (InvalidConfigException e) {
            throw e;
        } catch (SQLException sqlException){
            throw new InvalidConfigException(String.format("Failed to query column metadata for table %s.%s", databaseName, tableName),
                    sqlException);
        } catch (Exception e){
            throw new InvalidConfigException("DB Connection error", e);
        }

        logger.info("Table Columns databaseName: {},tableName: {}, columnInfo: {}", databaseName, tableName,
                tableColumnInfo);
        return tableColumnInfo;
    }


    // rewrite this 
    static void validateTranslationRulesAgainstTableColumnInfo(String streamId,
            List<DBTableColumnMetadata> dbTableColumnMetadataList,
            List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList) throws InvalidConfigException {
        final Map<String, DBTableColumnMetadata> dbTableColumnInfoMap =
                dbTableColumnMetadataList.stream().collect(Collectors.toMap(item -> item.getName().toUpperCase(), item -> item));
        // Run Validation on each column mapping rule
        recordFieldTranslationRuleDTOList.forEach(recordFieldTranslationRuleDTO -> {
            String columnNameUpper = recordFieldTranslationRuleDTO.getTargetColumn().toUpperCase();
            DBTableColumnMetadata tableColumnInfo = dbTableColumnInfoMap.get(columnNameUpper);
            // Check if Column exists in target db table
            if (tableColumnInfo == null) {
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError("DB Table does not have column with targetColumn name");
                return;
            }
            // Check SQL Type Name
            if(!tableColumnInfo.getSqlType().equalsIgnoreCase(recordFieldTranslationRuleDTO.getDataType())){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column data type does not match targetColumn, %s != %s ",
                        tableColumnInfo.getSqlType(),recordFieldTranslationRuleDTO.getDataType()));
                return;
            }
            // Check Column length for SQL_TYPES_WITH_VAR_LENGTH types
            if(SQL_TYPES_WITH_VAR_LENGTH.contains(tableColumnInfo.getSqlType()) &&
                    tableColumnInfo.getLength() < recordFieldTranslationRuleDTO.getMaxLength()){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column length less than mapping value maxLength, %s < %s ",
                        tableColumnInfo.getLength(),recordFieldTranslationRuleDTO.getMaxLength()));
                return;
            }

            if(SQL_TYPES_WITH_PRECISION_SCALE.contains(recordFieldTranslationRuleDTO.getDataType())){
                // precision validation 
                if (tableColumnInfo.getPrecision() == null) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                            "DB Table column has no settable precision for this column, %s of type %s ",
                            tableColumnInfo.getName(), tableColumnInfo.getSqlType()));
                    return;
                }
                
                if (recordFieldTranslationRuleDTO.getPrecision() != null && recordFieldTranslationRuleDTO.getPrecision() > tableColumnInfo.getPrecision()) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column precision less than mapping value precision, %s < %s ",
                        tableColumnInfo.getPrecision(),recordFieldTranslationRuleDTO.getPrecision()));
                    return;  
                }
                
                if (recordFieldTranslationRuleDTO.getPrecision() == null) {
                    recordFieldTranslationRuleDTO.setPrecision(tableColumnInfo.getPrecision());
                }
            
                // scale validation

                if (tableColumnInfo.getScale() == null) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                            "DB Table column has no settable scale for this column, %s of type %s ",
                            tableColumnInfo.getName(), tableColumnInfo.getSqlType()));
                    return;
                }
                
                if (recordFieldTranslationRuleDTO.getScale() != null && recordFieldTranslationRuleDTO.getScale() > tableColumnInfo.getScale()) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column scale less than mapping value scale, %s < %s ",
                        tableColumnInfo.getScale(),recordFieldTranslationRuleDTO.getScale()));
                    return;  
                }
                
                if (recordFieldTranslationRuleDTO.getScale() == null) {
                    recordFieldTranslationRuleDTO.setScale(tableColumnInfo.getScale());
                }

                if (recordFieldTranslationRuleDTO.getPrecision() < recordFieldTranslationRuleDTO.getScale()) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "Data mapping column's precision less than mapping column's scale, %s < %s ",
                        recordFieldTranslationRuleDTO.getPrecision(),recordFieldTranslationRuleDTO.getScale()));
                    return; 
                }
            }
            
            // Nullable Check
            if(!recordFieldTranslationRuleDTO.getRequired() && !tableColumnInfo.getNullable()){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(
                        "DB Table column is NOT NULLABLE but recordFieldTranslationRuleDTO->required is false");
                return;
            }
            recordFieldTranslationRuleDTO.setRuleValid(true);
            // Save java.Sql.Type code for later use
            recordFieldTranslationRuleDTO.setDataTypeCode(tableColumnInfo.getSqlTypeCode());
        });

        boolean result = recordFieldTranslationRuleDTOList
                .stream()
                .map(RecordFieldTranslationRuleDTO::isRuleValid)
                .reduce(true, (earlier, thisOne) -> earlier && thisOne);

        if (!result) {
            List<String> validationFailures = recordFieldTranslationRuleDTOList
                    .stream()
                    .filter(recordFieldTranslationRuleDTO -> !recordFieldTranslationRuleDTO.isRuleValid())
                    .map(recordFieldTranslationRuleDTO -> String.format("column: %s, error: %s"
                            ,recordFieldTranslationRuleDTO.getTargetColumn()
                            ,recordFieldTranslationRuleDTO.getValidationError()))
                    .collect(Collectors.toList());
            String validationFailureReport =  String.join("\n",validationFailures);
            logger.warn("Unable to Validate Table and or Table Columns, streamId: {}, validationFailures: {}",
                    streamId,validationFailureReport);
            throw new InvalidConfigException("Unable to verify streamRequest->recordFieldTranslationRule, Details: \n"
                    +validationFailureReport);
        }

    }

    /**
     * Validates the columns specified in the stream records translation rules
     * @param stream The stream
     * @throws InvalidConfigException when one or more translation rules mismatch the target table column definition
     */
    public void validateColumnConfig(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        // Target table name
        String tableName = stream.getTargetTableConf().getTableName();
        // Get column metadata
        List<DBTableColumnMetadata> dbTableColumnMetadataList = getTableColumnMetadata(stream,tableName);
        // Get record field translation rules
        List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = stream
                .getShreddingConfig()
                .getTransformationRules();
        // Validate translation rules against Table column metadata. If this fails it will throw an exception
        validateTranslationRulesAgainstTableColumnInfo(streamId,dbTableColumnMetadataList,recordFieldTranslationRuleDTOList);
    }

    /**
     * Validates the error table against a fixed schema if error table is specified for the stream
     * @param stream The stream
     * @throws InvalidConfigException when one or more translation rules mismatch the error table column definition
     */
    public void validateErrorTableColumnConfig(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        //Error table name
        String errorTableName = stream.getRecordErrorHandlingConfig() != null ?
                stream.getRecordErrorHandlingConfig().getRecordErrorHandlingConfigDTO().getErrorTableName() : null;
        if(errorTableName == null){
            logger.info("validateErrorTableColumnConfig() - error table not specified so no validation needed");
            return;
        }
        // Get column metadata
        List<DBTableColumnMetadata> dbTableColumnMetadataList = getTableColumnMetadata(stream,errorTableName);
        // Get record field translation rules
        // Validate translation rules against Table column metadata. If this fails it will throw an exception
        try {
            List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = stream.getRecordErrorHandlingConfig().getTransformationRules();
            validateTranslationRulesAgainstTableColumnInfo(streamId,
                    dbTableColumnMetadataList,
                    recordFieldTranslationRuleDTOList);
        }catch (InvalidConfigException invalidConfigException){
            throw new InvalidConfigException("Failed to validate ERROR Table",invalidConfigException);
        }
    }

    public void validateSourceConfig(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.debug("Validating source config for streamId: {}", streamId);
        if(stream.getSourceConfig().getSystemType() == StartStreamRequestDTO.SystemType.KAFKA){
            KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) stream.getSourceConfig();
            KafkaConnectionConfigDTO kafkaConnectionConfigDTO = kafkaStreamSourceConfig.getConnectionConfig();
            KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();
            String topic = kafkaConsumerConfigDTO.getTopicName();
            // Validate that topic exits
            int partitionCount = kafkaLookupService.getTopicPartitionCount(kafkaConnectionConfigDTO, kafkaConsumerConfigDTO.getTopicName());
            logger.info("Validated Kafka Config -streamId: {}, topic: {}, partitionCount: {}",streamId,topic,partitionCount);
            // Update consume partition offsets
            kafkaLookupService.updateOffsets(kafkaConnectionConfigDTO,kafkaConsumerConfigDTO);
        }else{
            throw new UnsupportedOperationException("KINESIS Support not yet implemented");
        }
    }
}