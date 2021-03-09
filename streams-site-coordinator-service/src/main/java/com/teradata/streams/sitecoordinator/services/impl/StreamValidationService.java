package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class StreamValidationService {
    Logger logger = LoggerFactory.getLogger(StreamValidationService.class);

    @Autowired
    private DBConnectionPool databaseConnectionPool;
    @Autowired
    private KafkaLookupService kafkaLookupService;

    private class TableColumn {
        String name;
        String sqlType;
        Integer sqlTypeCode;
        Boolean nullable;
        Integer precision;
        Integer scale;

        public TableColumn(String name, String sqlType, Integer sqlTypeCode, Boolean nullable, Integer precision, Integer scale) {
            this.name = name;
            this.sqlType = sqlType;
            this.sqlTypeCode = sqlTypeCode;
            this.nullable = nullable;
            this.precision = precision;
            this.scale = scale;
        }

        @Override
        public String toString() {
            return "TableColumn{" +
                    "name='" + name + '\'' +
                    ", sqlType='" + sqlType + '\'' +
                    ", sqlTypeCode=" + sqlTypeCode +
                    ", nullable=" + nullable +
                    ", precision=" + precision +
                    ", scale=" + scale +
                    '}';
        }
    }

    /**
     * @param stream Stream
     * @return Sextet [ ColumnName,SQLType,SQLTypeCode,isNullable,scale,precision ]
     * @throws InvalidConfigException if unable to connect or table does not exist
     */
    private List<TableColumn> getTableColumnMetadata(Stream stream) throws InvalidConfigException {

        String streamId = stream.getId();
        String tableName = stream.getTargetTableConf().getTableName();
        String databaseName = stream.getTargetTableConf().getDatabaseName();
        TeradataConnectionConfDTO teradataConnectionConfig = stream.getDatabaseConnectionConf();
        Connection connection;
        try {
            connection = databaseConnectionPool.getJDBCConnection(stream);
        } catch (Exception e) {
            logger.warn("getTableColumnMetadata() - Unable to get connection, streamId: {}",streamId);
            throw new InvalidConfigException("Failed to get DB Connection",e);
        }

        ResultSet rs = null;
        PreparedStatement preparedStatement = null;
        ResultSetMetaData rsMetadata;
        List<TableColumn> tableColumnInfo = new ArrayList<>();
        try {
            // @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-248] Revisit the logic to lookup the Table Columns
            String query = "Select * from " + databaseName + "." + tableName;
            preparedStatement = connection.prepareStatement(query);
            logger.info("Fetching resultset for Query {}", query);
            preparedStatement.setMaxRows(0);
            rs = preparedStatement.executeQuery();
            rs.next();
            // Get Resultset metadata to get Column definitions
            rsMetadata = rs.getMetaData();
            logger.info("Got resultset with column count {}", rsMetadata.getColumnCount());
            for (int i = 1; i <= rsMetadata.getColumnCount(); i++) {
                tableColumnInfo.add(
                        new TableColumn(
                                rsMetadata.getColumnName(i),
                                rsMetadata.getColumnTypeName(i),
                                rsMetadata.getColumnType(i),
                                rsMetadata.isNullable(i) == ResultSetMetaData.columnNullable,
                                rsMetadata.getPrecision(i),
                                rsMetadata.getScale(i)
                        ));
            }
        } catch (Throwable throwable) {
            logger.warn("Unable to fetch table Columns for tableName: {},databaseName: {}", tableName, databaseName, throwable);
            throw new InvalidConfigException("Failed to fetch table and column information from database", throwable);
        } finally {
            if (rs != null) {
                try {
                    rs.close();
                } catch (SQLException sqlException) {
                    //Ignore
                }
            }
            if (preparedStatement != null) {
                try {
                    preparedStatement.close();
                } catch (SQLException sqlException) {
                    //Ignore
                }
            }
        }
        logger.info("Table Columns databaseName: {},tableName: {}, columnInfo: {}", databaseName, tableName, tableColumnInfo);
        return tableColumnInfo;
    }


    void validateColumnConfig(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        String tableName = stream.getTargetTableConf().getTableName();

        //  Table Column -> [ ColumnName,SQLType,SQLTypeCode,isNullable,scale,precision ]
        List<TableColumn> columnMetadata =
                getTableColumnMetadata(stream);
        final Map<String, TableColumn> dbTableColumnInfoMap =
                columnMetadata.stream().collect(Collectors.toMap(item -> item.name.toUpperCase(), item -> item));
        boolean result = stream
                .getShreddingConfig()
                .getTransformationRules()
                .stream()
                .map(recordFieldTranslationRuleDTO -> {
                    String columnNameUpper = recordFieldTranslationRuleDTO.getTargetColumn().toUpperCase();
                    logger.debug("Attempting to validate Column {}", columnNameUpper);
                    TableColumn tableColumnInfo = dbTableColumnInfoMap.get(columnNameUpper);
                    if (tableColumnInfo == null) {
                        logger.warn("Unable to locate column: {} in database table {}", columnNameUpper, tableName);
                        return false;
                    }
                    boolean isvalid =
                            // Check SQL Type Name
                            tableColumnInfo.sqlType.equalsIgnoreCase(recordFieldTranslationRuleDTO.getDataType());
                    if (isvalid) {
                        // Save SQL Type code for later use
                        recordFieldTranslationRuleDTO.setDataTypeCode(tableColumnInfo.sqlTypeCode);
                    } else {
                        logger.warn("Unable to validate tableColumn, table: {}, column: {}", tableName, columnNameUpper);
                        return false;
                    }
                    logger.debug("Valid OK column: {} in database table {}", columnNameUpper, tableName);
                    return isvalid;
                }).reduce(true, (earlier, thisOne) -> earlier && thisOne);
        if (!result) {
            logger.warn("Unable to Validate Table and or Table Columns, streamId: {}", streamId);
            throw new InvalidConfigException("Unable to Validate Table and or Table Columns");
        }
    }


    void validateSourceConfig(Stream stream) throws InvalidConfigException {
        String streamId = stream.getId();
        logger.debug("Validating source config for streamId: {}", streamId);
        if(stream.getSourceConfig().getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA){
            KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) stream.getSourceConfig();
            KafkaConnectionConfigDTO kafkaConnectionConfigDTO = kafkaStreamSourceConfig.getKafkaConnectionConfigDTO();
            KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getKafkaConsumerConfigDTO();
            String topic = kafkaConsumerConfigDTO.getTopicName();
            int partitionCount = kafkaLookupService.getTopicPartitionCount(kafkaConnectionConfigDTO, kafkaConsumerConfigDTO.getTopicName());
            logger.info("Validated Kafka Config -streamId: {}, topic: {}, partitionCount: {}",streamId,topic,partitionCount);
        }else{
            // @TODO
            throw new InvalidConfigException("KINESIS Support not yet implemented");
        }
    }
}