package com.teradata.streams.sitecoordinator.services.impl;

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
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.math.MathContext;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

@Service
public class StreamValidationService {
    private static final Logger logger = LoggerFactory.getLogger(StreamValidationService.class);

    private static final Set<String> SQL_TYPES_WITH_VAR_LENGTH = new HashSet<>(
            Arrays.asList("CHAR", "VARCHAR","LONGVARCHAR","VARBINARY","LONGVARBINARY"));
    
    private static final Set<String> NUMERIC_SQL_TYPES_WITH_PRECISION_SCALE = new HashSet<>(
        Arrays.asList("DECIMAL","DEC","NUMERIC","NUMBER"));

    // this definition of NUMBER_MAXIMUM was copied from ingest-worker codebase - consider consolidating them
    // approximate min/max value for NUMBER(*) columns. The lack of precision at numbers this large make
    private static final BigDecimal NUMBER_MAXIMUM =  BigDecimal.TEN.pow(125).subtract(BigDecimal.ONE);

    @Autowired
    private DBConnectionPool databaseConnectionPool;

    @Autowired
    private EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

    @Autowired
    private SystemMetadataService systemMetadataService;

    @Value("${site-coordinator.stream.db.foreign-server-database:TD_SERVER_DB}")
    private String foreignServerDatabase;

    @Value("${site-coordinator.stream.db.foreign-server-table:stream_server}")
    private String foreignServerTable;


    /**
     * @param stream    Stream
     * @param tableName table Name for getting the column metadata
     * @return List of DBTableColumnMetadata from querying DB Table
     * @throws InvalidConfigException if unable to connect or table does not exist
     */
    public List<DBTableColumnMetadata> getTableColumnMetadata(Stream stream, String tableName) throws InvalidConfigException {
        String databaseName = AbstractIngestQueryManagerImpl.escapeObjectName(stream.getTargetTableConf().getDatabaseName());
        String queryTableName = AbstractIngestQueryManagerImpl.escapeObjectName(tableName);
        ResultSetMetaData rsMetadata;
        Map<String, DBTableColumnMetadata> columnMetadataMap = new HashMap<>();
        // @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-248] Revisit the logic to lookup the Table Columns
        // @TODO https://jira.td.teradata.com/jira/browse/STREAMING-1136 new jira to track this issue
        String selectQuery = String.format("Select * from %s.%s", databaseName, queryTableName);
        String helpTableQuery = String.format("help table %s.%s", databaseName, queryTableName);
        String primaryIndexQuery = String.format("select ColumnName from DBC.IndicesV where uniqueflag='Y' and DatabaseName='%s' and TableName='%s'", stream.getTargetTableConf().getDatabaseName(), tableName);
        logger.info("Fetching result sets. selectQuery: {}, helpTableQuery: {}, primaryIndexQuery: {}", selectQuery, helpTableQuery, primaryIndexQuery);
        try (Connection connection = databaseConnectionPool.getFreshJDBCConnection(stream.getId(),
                stream.getDatabaseConnectionConf());
             PreparedStatement preparedStatement1 = connection.prepareStatement(selectQuery);
             PreparedStatement preparedStatement2 = connection.prepareStatement(helpTableQuery);
             PreparedStatement primaryIndexPreparedStatement = connection.prepareStatement(primaryIndexQuery);
        ) {
            preparedStatement1.setMaxRows(0);
            try (ResultSet selectStarResultSet = preparedStatement1.executeQuery();
                 ResultSet helpTableResultSet = preparedStatement2.executeQuery();
                 ResultSet primaryIndexResultSet = primaryIndexPreparedStatement.executeQuery()) {
                selectStarResultSet.next();
                // Get Resultset metadata to get Column definitions
                rsMetadata = selectStarResultSet.getMetaData();
                logger.info("Got result set with column count {}", rsMetadata.getColumnCount());
                for (int i = 1; i <= rsMetadata.getColumnCount(); i++) {
                    String columnName = rsMetadata.getColumnName(i);
                    String columnSQLType = rsMetadata.getColumnTypeName(i);
                    int columnSQLTypeCode = rsMetadata.getColumnType(i);
                    int columnPrecision = rsMetadata.getPrecision(i);
                    int columnLength = getLength(rsMetadata, i);
                    int columnScale = rsMetadata.getScale(i);
                    boolean isNullable = rsMetadata.isNullable(i) == ResultSetMetaData.columnNullable;
                    columnMetadataMap.put(columnName,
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

                for (;helpTableResultSet.next();) {
                    String columnName = helpTableResultSet.getString("Column Name").trim();
                    if(!columnMetadataMap.containsKey(columnName)) {
                        continue;
                    }
                    DBTableColumnMetadata metadata = columnMetadataMap.get(columnName);
                    metadata.setMaxLengthInBytes(helpTableResultSet.getInt("Max Length"));
                    Integer characterType = helpTableResultSet.getInt("Char Type");
                    metadata.setCharacterType(characterType);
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
                logger.error("sqlException - sqlException: {}", sqlException);
                throw new InvalidConfigException(String.format("Failed to read column metadata for table from %s.%s", databaseName, queryTableName),
                        sqlException);
            }
        } catch (InvalidConfigException e) {
            throw e;
        } catch (SQLException sqlException){
            logger.error("sqlException - sqlException: {}", sqlException);
            throw new InvalidConfigException(String.format("Failed to query column metadata for table %s.%s", databaseName, queryTableName),
                    sqlException);
        } catch (Exception e){
            logger.error("exception - sqlException: {}", e);
            throw new InvalidConfigException("DB Connection error", e);
        }
        List<DBTableColumnMetadata> tableColumnInfo = columnMetadataMap.values().stream().collect(Collectors.toList());
        logger.info("Table Columns databaseName: {},tableName: {}, columnInfo: {}", databaseName, queryTableName,
                tableColumnInfo);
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
            logger.warn("Unable to Validate Table and or Table Columns - validationFailures: {}", validationFailureReport);
            throw new InvalidConfigException("Unable to verify streamRequest->recordFieldTranslationRule, Details: \n"
                    +validationFailureReport);
        }

    }

    public static boolean validateMatchingColumnType(String dtoDataType, String tableDataType) {
        // checking for valid pseudonyms.
        if (isCharacterType(dtoDataType)) {
            return isCharacterType(tableDataType);
        } else if (isIntegerType(dtoDataType)) {
            return isIntegerType(tableDataType);
        } else if (isDecimalType(dtoDataType)) {
            return isDecimalType(tableDataType);
        } else if (isFloatType(dtoDataType)) {
            return isFloatType(tableDataType);
        } else {
            return tableDataType.equalsIgnoreCase(dtoDataType);
        }
    }

    // CHAR
    private static boolean isCharacterType(String type) {
        return (
            type.equalsIgnoreCase("CHAR")
        );
    }

        // INT, INTEGER
        private static boolean isIntegerType(String type) {
            return (
                type.equalsIgnoreCase("INT") ||
                type.equalsIgnoreCase("INTEGER")
            );
        }

    // NUMERIC, DECIMAL, DEC
    private static boolean isDecimalType(String type) {
        return (
            type.equalsIgnoreCase("DECIMAL") ||
            type.equalsIgnoreCase("DEC") ||
            type.equalsIgnoreCase("NUMERIC")
        );
    }

        // FLOAT, REAL, DOUBLE PRECISION
    private static boolean isFloatType(String type) {
        return (
            type.equalsIgnoreCase("FLOAT") ||
            type.equalsIgnoreCase("REAL") ||
            type.equalsIgnoreCase("DOUBLE PRECISION")
        );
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
        List<String> foreignServerTables = systemMetadataService.getSqleTables(stream.getDatabaseConnectionConf(),
                foreignServerDatabase, TeradataSQLEConstants.AccessRight.RETRIEVE_OR_SELECT,
                TeradataSQLEConstants.TableKind.FOREIGN_SERVER_OBJECT);

        if (foreignServerTables.isEmpty() || !foreignServerTables.get(0).equals(foreignServerTable)) {
            throw new InvalidConfigException("Failed to validate access to Foreign Server Table");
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
            throw new InvalidConfigException("Failed to validate ERROR Table", invalidConfigException);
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
            // column metadata for the QG connector, so the maxLengthInBytes field is set instead of maxLength.
            if (recordFieldTranslationRuleDTO.getDataType().equals("VARCHAR") 
                    && recordFieldTranslationRuleDTO.getMaxLengthInBytes() == null) {
                recordFieldTranslationRuleDTO.setMaxLengthInBytes(tableColumnInfo.getMaxLengthInBytes());
            } else if (recordFieldTranslationRuleDTO.getMaxLength() == null) {
                recordFieldTranslationRuleDTO.setMaxLength(tableColumnInfo.getMaxLengthInBytes());
            }
            recordFieldTranslationRuleDTO.setRuleValid(true);
            // Save java.Sql.Type code for later use
            recordFieldTranslationRuleDTO.setDataTypeCode(tableColumnInfo.getSqlTypeCode());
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
                    SQL_TYPES_WITH_VAR_LENGTH.contains(tableColumnInfo.getSqlType()) &&
                    tableColumnInfo.getLength() < recordFieldTranslationRuleDTO.getMaxLength()){
                recordFieldTranslationRuleDTO.setRuleValid(false);
                recordFieldTranslationRuleDTO.setValidationError(String.format(
                        "DB Table column length less than mapping value maxLength, %s < %s ",
                        tableColumnInfo.getLength(),recordFieldTranslationRuleDTO.getMaxLength()));
                return;
            }

            if(NUMERIC_SQL_TYPES_WITH_PRECISION_SCALE.contains(recordFieldTranslationRuleDTO.getDataType())){

                // The plan is:
                // * ignore/disregard specified in mapping rules scale and precision values (if any)
                // * if minimal/maximum values are specified (in the mapping rules)
                //      - they should be checked against actual (pulled from DB) scale and precision
                //        and fail if they (min/max values) allow values that will not fit into the DB.

                // check max value
                String strMaxValue = recordFieldTranslationRuleDTO.getMaxValue();
                if (strMaxValue != null && !strMaxValue.isEmpty()){
                    BigDecimal maxValueFromTranslationRule = new BigDecimal(strMaxValue);
                    BigDecimal maximumPossible = getMaxValueForScaleAndPrecision(
                            tableColumnInfo.getPrecision(), tableColumnInfo.getScale());
                    if (maxValueFromTranslationRule.compareTo(maximumPossible) > 0) {    // returns: 1 as this BigDecimal is numerically greater than parameter.
                        recordFieldTranslationRuleDTO.setRuleValid(false);
                        recordFieldTranslationRuleDTO.setValidationError(String.format(
                                "Specified maximum value (%f) exceeds maximum allowed value (%f) for column %s of type %s ",
                                maxValueFromTranslationRule, maximumPossible, tableColumnInfo.getName(), tableColumnInfo.getSqlType()));
                        return;
                    }
                }

                // check min value
                String strMinValue = recordFieldTranslationRuleDTO.getMinValue();
                if (strMinValue != null && !strMinValue.isEmpty()){
                    BigDecimal minValueFromTranslationRule = new BigDecimal(strMinValue);
                    BigDecimal minimumPossible = getMaxValueForScaleAndPrecision(tableColumnInfo.getPrecision(), tableColumnInfo.getScale()).negate();
                    if (minValueFromTranslationRule.compareTo(minimumPossible) < 0) {    // returns: -1 as this BigDecimal is numerically less than parameter.
                        recordFieldTranslationRuleDTO.setRuleValid(false);
                        recordFieldTranslationRuleDTO.setValidationError(String.format(
                                "Specified minimum value (%f) is less than minimum allowed value (%f) for column %s of type %s ",
                                minValueFromTranslationRule, minimumPossible, tableColumnInfo.getName(), tableColumnInfo.getSqlType()));
                        return;
                    }
                }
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
            // Save java.Sql.Type code for later use
            recordFieldTranslationRuleDTO.setDataTypeCode(tableColumnInfo.getSqlTypeCode());
            recordFieldTranslationRuleDTO.setMaxLengthInBytes(tableColumnInfo.getMaxLengthInBytes());
            recordFieldTranslationRuleDTO.setCharacterType(tableColumnInfo.getCharacterType());
        });
    }

    /**
     * Returns the length in bytes of the column based on its type. Variable types (such as
     * varchar) use the column precision, fixed types (like INTEGER) use the number of bytes
     * to store the data based on the TD docs:
     * https://docs.teradata.com/r/Ri8d7iL59tIPr1FZNKPLMw/6VjL1JrPzzG8ldVucmN2VA
     * @param metaData Metadata of the table
     * @param columnNum Index into the array
     * @return
     * @throws SQLException
     */
    private static int getLength(ResultSetMetaData metaData, int columnNum) throws SQLException {
        String columnType = metaData.getColumnTypeName(columnNum);
        if (SQL_TYPES_WITH_VAR_LENGTH.contains(columnType)) {
            return metaData.getPrecision(columnNum);
        }
        
        switch (columnType) {
            case "BLOB":
            case "CLOB":
                return metaData.getPrecision(columnNum);

            /* DateTime category */
            case "DATE":
                return 4;
            case "TIME":
                return 6;
            case "TIMESTAMP":
                return 10;
            case "TIME WITH TIME ZONE":
                return 8;
            case "TIMESTAMP WITH TIME ZONE":
                return 12;

            /* Numeric category */
            case "BYTEINT":
                return 1;
            case "SMALLINT":
                return 2;
            case "INTEGER":
                return 4;
            case "BIGINT":
                return 8;
            case "NUMERIC":
            case "DEC":
            case "DECIMAL":
                return 16;

            // 8 byte double
            case "FLOAT":
            case "REAL":
            case "DOUBLE PRECISION":
                return 8;

            case "NUMBER":
                return 18;
            default:
                return 0;
        }
    }

    /**
     * Returns the maximum value for the given scale and precision
     * @param scale Scale of a numeric DB column
     * @param precision Precision of a numeric DB column
     * @return Maximum value
     */
    private static BigDecimal getMaxValueForScaleAndPrecision(Integer precision, Integer scale) {
        // this block deals with negative (or missing) precisions which are symptomatic to NUMBER SQL-type
        if (precision == null || precision <= 0) {
            return NUMBER_MAXIMUM;
        }

        // an example:
        // DECIMAL(3,2) has the range is -9.99 through 9.99
        // this func (given precision=3 and scale=2) will return 9.99
        // the minimum value can be obtained by negating (* -1.0) the maximum value
        return BigDecimal.TEN.pow(precision-scale, MathContext.DECIMAL128)
                .subtract(BigDecimal.TEN.pow(-scale, MathContext.DECIMAL128));
    }
}
