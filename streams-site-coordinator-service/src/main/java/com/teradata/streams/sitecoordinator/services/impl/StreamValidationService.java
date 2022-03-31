package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.common.TeradataDataTypeUtils;
import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO.DataFormat;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.models.ShreddingConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.services.StreamValidation;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.services.utils.SQLTypeValidationUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.MessageFormat;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants.TableKind.FOREIGN_SERVER_OBJECT;

public class StreamValidationService implements StreamValidation {
    private static final Logger logger = LoggerFactory.getLogger(StreamValidationService.class);

    private DBConnectionPool databaseConnectionPool;

    private EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

    private SystemMetadataService systemMetadataService;

    private String foreignServerDatabase;

    private String foreignServerTable;

    public static final String HELP_TABLE_QUERY = "help table %s.%s";

    public  static final String PRIMARY_INDEX_QUERY = "select ColumnName from DBC.IndicesV where uniqueflag='Y' and DatabaseName='%s' and TableName='%s'";

    public StreamValidationService(DBConnectionPool databaseConnectionPool,
                                   EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory,
                                   SystemMetadataService systemMetadataService,
                                   Environment env) {
        this.databaseConnectionPool = databaseConnectionPool;
        this.eventStreamingSystemServiceFactory = eventStreamingSystemServiceFactory;
        this.systemMetadataService = systemMetadataService;
        this.foreignServerDatabase = env.getProperty("site-coordinator.stream.db.foreign-server-database", "TD_SERVER_DB");
        this.foreignServerTable = env.getProperty("site-coordinator.stream.db.foreign-server", "stream_server");
    }


    /**
     * @param stream    Stream
     * @param tableName table Name for getting the column metadata
     * @return List of DBTableColumnMetadata from querying DB Table
     * @throws InvalidConfigException if unable to connect or table does not exist
     */
    public List<DBTableColumnMetadata> getTableColumnMetadata(Stream stream, String tableName) throws InvalidConfigException {
        String databaseName = AbstractIngestQueryManagerImpl.escapeObjectName(stream.getTargetTableConf().getDatabaseName());
        String queryTableName = AbstractIngestQueryManagerImpl.escapeObjectName(tableName);

        Map<String, DBTableColumnMetadata> columnMetadataMap = new HashMap<>();
        // for more details on help method and how its being mapped to different types look at 
        // https://teraworks.teradata.com/pages/viewpage.action?spaceKey=TDMCLOUD&title=STREAMING-1136+Investigation
        String helpTableQuery = String.format(HELP_TABLE_QUERY, databaseName, queryTableName);
        String primaryIndexQuery = String.format(PRIMARY_INDEX_QUERY, stream.getTargetTableConf().getDatabaseName(), tableName);
        logger.debug("Fetching result sets , helpTableQuery: {}, primaryIndexQuery: {}", helpTableQuery, primaryIndexQuery);
        try (Connection connection = databaseConnectionPool.getFreshJDBCConnection(stream.getId(),
                stream.getDatabaseConnectionConf());
             PreparedStatement helpQueryStatement = connection.prepareStatement(helpTableQuery);
             PreparedStatement primaryIndexPreparedStatement = connection.prepareStatement(primaryIndexQuery);
        ) {
            try (ResultSet helpTableResultSet = helpQueryStatement.executeQuery();
                 ResultSet primaryIndexResultSet = primaryIndexPreparedStatement.executeQuery()) {
                
                while(helpTableResultSet.next()) {
                  
                    String columnName = helpTableResultSet.getString("Column Name").trim();
                    Integer columnCharacterType = helpTableResultSet.getInt("Char Type");
                    boolean isNullable =  helpTableResultSet.getString("Nullable").trim().equals("Y");
                    String columnSQLType = TeradataDataTypeUtils.getDataTypeFromDataTypeCode(helpTableResultSet.getString("Type").trim()); 

                    int decimalTotalDigits = helpTableResultSet.getInt("Decimal Total Digits");
                    int decimalFractionDigits =  helpTableResultSet.getInt("Decimal Fractional Digits");
                    Integer columnPrecision = TeradataDataTypeUtils.getPrecision(columnSQLType, decimalTotalDigits, decimalFractionDigits);
                    Integer columnScale = TeradataDataTypeUtils.getScale(columnSQLType, decimalFractionDigits);

                    int maxLengthInBytes =  helpTableResultSet.getInt("Max Length");
                    Integer columnLength = null;

                    if(TeradataDataTypeUtils.isVariableLengthType(columnSQLType)){
                        columnLength = maxLengthInBytes/TeradataDataTypeUtils.bytesPerCharacter(columnCharacterType);
                    } else {
                        columnLength = maxLengthInBytes;
                    }

                    var columnMetadata = new DBTableColumnMetadata(
                                    columnName,
                                    columnSQLType,
                                    columnCharacterType,
                                    isNullable,
                                    columnPrecision,
                                    columnScale,
                                    columnLength,
                                    maxLengthInBytes);
                    
                    logger.debug("value returned by help for {} is {}", columnName, columnMetadata);
                    columnMetadataMap.put(columnName, columnMetadata);
                }

                for(;primaryIndexResultSet.next();){
                    String columnName = primaryIndexResultSet.getString("ColumnName").trim();
                    if(!columnMetadataMap.containsKey(columnName)) {
                        continue;
                    }
                    DBTableColumnMetadata metadata = columnMetadataMap.get(columnName);
                    metadata.setPrimaryKeyColumn(true);
                }
            } catch (SQLException sqlException) {
                logger.error("sqlException - streamId: {}, sqlException: {}", stream.getId(), sqlException);
                throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.TERADATA_DATABASE_CONNECTION_ERROR_MESSAGE, databaseName, queryTableName));
            }
        } catch (InvalidConfigException e) {
            throw e;
        } catch (SQLException sqlException){
            logger.error("sqlException - streamId: {}, sqlException: {}", stream.getId(), sqlException);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.TERADATA_DATABASE_CONNECTION_ERROR_MESSAGE, databaseName, queryTableName));
        } catch (Exception e){
            logger.error("exception - streamId: {}, sqlException: {}", stream.getId(), e);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.TERADATA_DATABASE_CONNECTION_ERROR_MESSAGE, databaseName, queryTableName));
        }
        List<DBTableColumnMetadata> tableColumnInfo = columnMetadataMap.values().stream().collect(Collectors.toList());
        logger.info("Table Columns - streamId: {}, databaseName: {},tableName: {}, columnInfo: {}", stream.getId(), databaseName, queryTableName, tableColumnInfo);
        return tableColumnInfo;
    }

    // rewrite this 
    static void validateTranslationRulesAgainstTableColumnInfo(String streamId,
                                                               List<DBTableColumnMetadata> dbTableColumnMetadataList,
                                                               ShreddingConfig shreddingConfig) throws InvalidConfigException {
        List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = shreddingConfig.getTransformationRules();
        final Map<String, DBTableColumnMetadata> dbTableColumnInfoMap =
                dbTableColumnMetadataList.stream().collect(Collectors.toMap(item -> item.getName().toUpperCase(), item -> item));

        DataFormat dataFormat = shreddingConfig.getStreamRecordParsingConfigDTO().getDataFormat();
        if (dataFormat == DataFormat.RAW_BINARY || dataFormat == DataFormat.RAW_TEXT) {
            validateTranslationRulesForRawColumns(dbTableColumnInfoMap, shreddingConfig);
        }
        else {
            validateTranslationRulesForStructuredColumns(dbTableColumnInfoMap, recordFieldTranslationRuleDTOList);
        }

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
            logger.warn("Unable to Validate Table and or Table Columns - streamId: {}, validationFailures: {}", streamId,
                validationFailureReport);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.TERADATA_DATABASE_TRANSFORMATION_RULES_ERROR_MESSAGE,
                validationFailureReport));
        }

    }

    public static boolean validateMatchingColumnType(String dtoDataType, String tableDataType) {
        // checking for valid pseudonyms.
        if (TeradataDataTypeUtils.isCharacterType(dtoDataType)) {
            return TeradataDataTypeUtils.isCharacterType(tableDataType);
        } else if (TeradataDataTypeUtils.isIntegerType(dtoDataType)) {
            return TeradataDataTypeUtils.isIntegerType(tableDataType);
        } else if (TeradataDataTypeUtils.isDecimalType(dtoDataType)) {
            return TeradataDataTypeUtils.isDecimalType(tableDataType);
        } else if (TeradataDataTypeUtils.isFloatType(dtoDataType)) {
            return TeradataDataTypeUtils.isFloatType(tableDataType);
        } else {
            return tableDataType.equalsIgnoreCase(dtoDataType);
        }
    }

    /**
     * Validates rules against the database table. Should only be used for structured formats
     * @param streamId Stream id
     * @param dbTableColumnMetadataList column metadata
     * @param translationRules Translation rules for structured data
     * @throws InvalidConfigException
     */
    static void validateTranslationRulesAgainstTableColumnInfo(String streamId,
                                                               List<DBTableColumnMetadata> dbTableColumnMetadataList,
                                                               List<RecordFieldTranslationRuleDTO> translationRules) throws InvalidConfigException {
        ShreddingConfig shreddingConfig = new ShreddingConfig();
        shreddingConfig.setTransformationRules(translationRules);
        StreamRecordParsingConfigDTO streamRecordParsingConfigDTO = new StreamRecordParsingConfigDTO();
        // The format just needs to be any structured one, so JSON works
        streamRecordParsingConfigDTO.setDataFormat(DataFormat.JSON);
        shreddingConfig.setStreamRecordParsingConfigDTO(streamRecordParsingConfigDTO);
        validateTranslationRulesAgainstTableColumnInfo(streamId, dbTableColumnMetadataList, shreddingConfig);
    }

    public void validateAccessToForeignServerTable(Stream stream) throws InvalidConfigException {

        List<TeradataSQLEConstants.TableKind> tableKinds = List.of(FOREIGN_SERVER_OBJECT);

        List<String> foreignServerTables = systemMetadataService.getSqleTables(stream.getDatabaseConnectionConf(),
                foreignServerDatabase, TeradataSQLEConstants.AccessRight.RETRIEVE_OR_SELECT, tableKinds);
        logger.trace("User has SELECT privileges on the following foreign tables: {}", foreignServerTables);

        if (!foreignServerTables.contains(foreignServerTable)) {
            logger.error("The user does not have SELECT privileges on the following foreign server: {} - streamId: {}",
                stream.getId(), foreignServerTables);
            throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.TERADATA_DATABASE_FOREIGN_SERVER_ERROR_MESSAGE,
                foreignServerTable));
        }
    }

    /**
     * Validates the columns specified in the stream records translation rules
     * @param stream The stream
     * @throws InvalidConfigException when one or more translation rules mismatch the target table column definition
     */
    public void validateColumnConfig(Stream stream) throws InvalidConfigException {
        // Target table name
        String tableName = stream.getTargetTableConf().getTableName();
        // Get column metadata
        List<DBTableColumnMetadata> dbTableColumnMetadataList = getTableColumnMetadata(stream,tableName);
        // Validate translation rules against Table column metadata. If this fails it will throw an exception
        validateTranslationRulesAgainstTableColumnInfo(stream.getId(), dbTableColumnMetadataList, stream.getShreddingConfig());
    }

    /**
     * Validates the error table against a fixed schema if error table is specified for the stream
     * @param stream The stream
     * @throws InvalidConfigException when one or more translation rules mismatch the error table column definition
     */
    public void validateErrorTableColumnConfig(Stream stream) throws InvalidConfigException {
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
            validateTranslationRulesAgainstTableColumnInfo(stream.getId(),
                    dbTableColumnMetadataList,
                    recordFieldTranslationRuleDTOList);
        }catch (InvalidConfigException invalidConfigException) {
            logger.error("Failed to validate ERROR Table - error: {}", invalidConfigException);
            throw new InvalidConfigException(MessageFormat.format(
                ErrorMessageTemplates.TERADATA_DATABASE_ERROR_TABLE_SCHEMA_ERROR_MESSAGE, invalidConfigException));
        }
    }

    public void validateEventStreamingSystemConfig(Stream stream) throws InvalidConfigException {
        logger.debug("Validating Event streaming system config");

        StartStreamRequestDTO.SystemType eventStreamingSystemType = stream.getSourceConfig().getSystemType();
        EventStreamingSystemService eventStreamingSystemService =
                eventStreamingSystemServiceFactory.get(eventStreamingSystemType);

        eventStreamingSystemService.validateConfig(stream);
    }
    
    private static void validateTranslationRulesForRawColumns(Map<String, DBTableColumnMetadata> dbTableColumnInfoMap, 
                                                              ShreddingConfig shreddingConfig) {
        DataFormat format = shreddingConfig.getStreamRecordParsingConfigDTO().getDataFormat();
        StreamRecordParsingConfigDTO parsingConfigDTO = shreddingConfig.getStreamRecordParsingConfigDTO();
        List<RecordFieldTranslationRuleDTO> rules = shreddingConfig.getTransformationRules();
        rules.forEach(recordFieldTranslationRuleDTO -> {
            String columnNameUpper = recordFieldTranslationRuleDTO.getTargetColumn().toUpperCase();
            DBTableColumnMetadata tableColumnInfo = dbTableColumnInfoMap.get(columnNameUpper);
            // Check if Column exists in target db table
            if (tableColumnInfo == null) {
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError("DB Table does not have column with targetColumn name");
                return;
            }
            // Check SQL Type Name
            if (format == DataFormat.RAW_BINARY) {
                // Check timestamp column if necessary
                String timestampName = parsingConfigDTO.getRawBinaryTimestampColumnName();
                boolean isTimestampColumn = tableColumnInfo.getName().equalsIgnoreCase(timestampName);
                if (isTimestampColumn && !tableColumnInfo.getSqlType().equalsIgnoreCase("TIMESTAMP")) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError("Raw Binary Timestamp column is not of type " +
                            "TIMESTAMP: type= " + tableColumnInfo.getSqlType());
                    return;
                }
                
                boolean isBodyColumn = tableColumnInfo.getName()
                        .equalsIgnoreCase(parsingConfigDTO.getRawBinaryBodyColumnName());
                if (isBodyColumn && !(tableColumnInfo.getSqlType().equalsIgnoreCase("BLOB") 
                        || tableColumnInfo.getSqlType().equalsIgnoreCase("VARBYTE"))) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError("Raw Binary Body column needs to be type BLOB or " +
                            "VARBYTE, not " + tableColumnInfo.getSqlType());
                    return;
                }

                if (!validateMatchingColumnType(recordFieldTranslationRuleDTO.getDataType(),
                        tableColumnInfo.getSqlType())) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                            "DB Table column data type does not match targetColumn data type, %s != %s ",
                            tableColumnInfo.getSqlType(), recordFieldTranslationRuleDTO.getDataType()));
                    return;
                }
            } else {
                // Check timestamp column if necessary
                String timestampName = parsingConfigDTO.getRawTextTimestampColumnName();
                boolean isTimestampColumn = tableColumnInfo.getName().equalsIgnoreCase(timestampName);
                if (isTimestampColumn && !tableColumnInfo.getSqlType().equalsIgnoreCase("TIMESTAMP")) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError("Raw Text Timestamp column is not of type " +
                            "TIMESTAMP: type= " + tableColumnInfo.getSqlType());
                    return;
                }
                
                boolean isBodyColumn = tableColumnInfo.getName()
                        .equalsIgnoreCase(parsingConfigDTO.getRawTextBodyColumnName());
                if (isBodyColumn && !(tableColumnInfo.getSqlType().equalsIgnoreCase("CLOB")
                        || tableColumnInfo.getSqlType().equalsIgnoreCase("VARCHAR"))) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError("Raw Text Body column needs to be type CLOB or " +
                            "VARCHAR, not " + tableColumnInfo.getSqlType());
                    return;
                }

                if (!validateMatchingColumnType(recordFieldTranslationRuleDTO.getDataType(),
                        tableColumnInfo.getSqlType())) {
                    recordFieldTranslationRuleDTO.setRuleValid(false);
                    recordFieldTranslationRuleDTO.setValidationError(String.format(
                            "DB Table column data type does not match targetColumn data type, %s != %s ",
                            tableColumnInfo.getSqlType(), recordFieldTranslationRuleDTO.getDataType()));
                    return;
                }
            }
            
            // At this point the rule is valid.
            // Assigning the translation rule precision and scale to the one coming from Database table metadata
            if (tableColumnInfo.getPrecision() != null && tableColumnInfo.getPrecision() > 0) {
                recordFieldTranslationRuleDTO.setPrecision(tableColumnInfo.getPrecision());
            } else {
                recordFieldTranslationRuleDTO.setPrecision(null);
            }
            recordFieldTranslationRuleDTO.setScale(tableColumnInfo.getScale());

            // Set the max length if one wasn't given. VARCHARs are treated a little differently when creating the 
            // column metadata for the QG connector, so the maxLengthInBytes field is set.
            boolean isTextType = recordFieldTranslationRuleDTO.getDataType().equals("VARCHAR")
                    || recordFieldTranslationRuleDTO.getDataType().equals("CLOB");
            if (isTextType && recordFieldTranslationRuleDTO.getMaxLengthInBytes() == null) {
                recordFieldTranslationRuleDTO.setMaxLengthInBytes(tableColumnInfo.getMaxLengthInBytes());
            }
            if (recordFieldTranslationRuleDTO.getMaxLength() == null) {
                recordFieldTranslationRuleDTO.setMaxLength(tableColumnInfo.getMaxLengthInBytes());
            }
            recordFieldTranslationRuleDTO.setRequired(true);
            recordFieldTranslationRuleDTO.setRuleValid(true);
            recordFieldTranslationRuleDTO.setCharacterType(tableColumnInfo.getCharacterType());
        });
    }
    
    private static void validateTranslationRulesForStructuredColumns(Map<String, DBTableColumnMetadata> dbTableColumnInfoMap, 
                                                                     List<RecordFieldTranslationRuleDTO> rules) {
        // Run Validation on each column mapping rule
        rules.forEach(recordFieldTranslationRuleDTO -> {
            String columnNameUpper = recordFieldTranslationRuleDTO.getTargetColumn().toUpperCase();
            DBTableColumnMetadata tableColumnInfo = dbTableColumnInfoMap.get(columnNameUpper);
            // Check if Column exists in target db table
            if (tableColumnInfo == null) {
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError("DB Table does not have column with targetColumn name");
                return;
            }
            if (tableColumnInfo.isPrimaryKeyColumn()) {
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError("Primary key columns or Unique key columns are not supported.");
                return;
            }
            // Check SQL Type Name
            if(!validateMatchingColumnType(recordFieldTranslationRuleDTO.getDataType(), tableColumnInfo.getSqlType())){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column data type does not match targetColumn, %s != %s ",
                        tableColumnInfo.getSqlType(),recordFieldTranslationRuleDTO.getDataType()));
                return;
            }
            // Check Column length for SQL_TYPES_WITH_VAR_LENGTH types
            if(recordFieldTranslationRuleDTO.getMaxLength() != null &&
                    TeradataDataTypeUtils.isVariableLengthType(tableColumnInfo.getSqlType()) &&
                    tableColumnInfo.getLength() < recordFieldTranslationRuleDTO.getMaxLength()){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column length less than mapping value maxLength, %s < %s ",
                        tableColumnInfo.getLength(),recordFieldTranslationRuleDTO.getMaxLength()));
                return;
            }

            // define min/max values for columns.

            boolean hasValidBounds = SQLTypeValidationUtils.validateMinMaxValues(recordFieldTranslationRuleDTO, tableColumnInfo);
            // if rule is not valid, break out of method.
            if (!hasValidBounds) {
                return;
            }


            // Nullable Check
            if(!recordFieldTranslationRuleDTO.getRequired() && !tableColumnInfo.getNullable()){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(
                        "DB Table column is NOT NULLABLE but recordFieldTranslationRuleDTO->required is false");
                return;
            }

            // min/max length reconciliation
            if (recordFieldTranslationRuleDTO.getDataType().equals("VARCHAR") || recordFieldTranslationRuleDTO.getDataType().equals("CHAR")) {
                // if there's no user-provided max length, use the column length from the database for validation
                if (recordFieldTranslationRuleDTO.getMaxLength() == null) {
                    recordFieldTranslationRuleDTO.setMaxLength(tableColumnInfo.getLength());
                }
                // use the column's max length in bytes as the field size
                recordFieldTranslationRuleDTO.setMaxLengthInBytes(tableColumnInfo.getMaxLengthInBytes());
            } else if (recordFieldTranslationRuleDTO.getMaxLength() == null) {
                // all other data types use the data type's maximum size as the field size
                recordFieldTranslationRuleDTO.setMaxLength(tableColumnInfo.getLength());
            }

            // At this point the rule is valid.
            // Matching the translation rule precision and scale to the one coming from Database table
            // metadata
            if (recordFieldTranslationRuleDTO.getPrecision() == null) {
                recordFieldTranslationRuleDTO.setPrecision(tableColumnInfo.getPrecision());
            }
            if (recordFieldTranslationRuleDTO.getScale() == null) {
                recordFieldTranslationRuleDTO.setScale(tableColumnInfo.getScale());
            }
            recordFieldTranslationRuleDTO.setRuleValid(true);
            recordFieldTranslationRuleDTO.setMaxLengthInBytes(tableColumnInfo.getMaxLengthInBytes());
            recordFieldTranslationRuleDTO.setCharacterType(tableColumnInfo.getCharacterType());
        });
    }
}
