package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class TeradataDBService {
    Logger logger = LoggerFactory.getLogger(TeradataDBService.class);

    private Connection getJDBCConnection(Map<String, String> properties) throws Exception, AssertionError {
        try {
            Class.forName("com.teradata.jdbc.TeraDriver"); //Load Teradata JDBC driver
        } catch (ClassNotFoundException e) {
            logger.error("Unable to load TD Driver", e);
            throw new Exception(e);
        }
        String host = properties.get("host");
        String logmech = properties.get("logmech");

        String url = "jdbc:teradata://" + host;

        if (logmech.toLowerCase().equals("jwt")) {
            String jwt = properties.getOrDefault("jwt", null);
            assert jwt != null : "TDConnection - logmech = jwt but TD->connectionProperties->jwt value not specified";
            logger.info("JWT logmech");
            url += "/LOGMECH=JWT,LOGDATA=token=" + jwt;
        } else if (logmech.toLowerCase().equals("ldap")) {
            logger.info("LDAP logmech");
            url += "/LOGMECH=LDAP";
        } else {
            logger.info("TD2 logmech");
        }

        logger.info("Attempting to connect to database.");
        Connection connection;
        if (logmech.toLowerCase().equals("jwt")) {
            try {
                connection = DriverManager.getConnection(url);
            } catch (SQLException sqlException) {
                throw new InvalidConfigException("Could not Connect to Destination DB",sqlException);
            }
        } else {
            String username = properties.getOrDefault("username", null);
            String password = properties.getOrDefault("password", null);
            assert username != null : "TDConnection - logmech != jwt TD->connectionProperties->username not specified";
            assert password != null : "TDConnection - logmech != jwt TD->connectionProperties->password not specified";
            try {
                connection = DriverManager.getConnection(url, username, password);
            } catch (SQLException sqlException) {
                throw new InvalidConfigException("Could not Connect to Destination DB",sqlException);
            }
        }

        return connection;

    }

    private boolean checkTableExists(Connection connection, String tableName) {
        ResultSet rs = null;
        boolean tableFound = false;
        try {
            rs = connection.getMetaData().getTables(null, null, null, new String[]{tableName});
            tableFound = rs != null && rs.next();
        } catch (SQLException sqlException) {
            logger.error("Unable to fetch table info", sqlException);
        } finally {
            try {
                if (rs != null) rs.close();
            } catch (SQLException sqlException) {
                logger.error("Failed to close connection");
            }
        }
        return tableFound;
    }

    /***
     * @param connection JDBC Connection
     * @param tableName Destination DB table
     * @param mappingRuleDTOs Description of fields in the incoming record stream. each field has as corresponding
     *                        column in the destination DB table. The field attributes such as its type, length
     *                        ,precision etc must be compatible with the database column attribtues
     *
     * @return
     */
    private List<String> checkTableColumns(Connection connection, String tableName, List<RecordFieldTranslationRuleDTO> mappingRuleDTOs) {
        ResultSet rs = null;
        // Create a reference dictionary of the Data mapping rules with tableColumnName uppercased as key.
        // SQL names are case insensitive so Key is upper cased to enable comparing with SQL column names upper cased
        Map<String, RecordFieldTranslationRuleDTO> columnRuleMap = mappingRuleDTOs
                .stream()
                .collect(
                        Collectors
                                .toMap(
                                        mappingRuleDTO -> mappingRuleDTO.getTargetColumn().toUpperCase(),
                                        mappingRuleDTO -> mappingRuleDTO));

        List<String> errors = new ArrayList<String>();
        logger.info("Data Mapping rule validation begin for table {}", tableName);

        try {
            // @TODO [https://jira.td.teradata.com/jira/browse/STREAMING-248] Revisit the logic to lookup the Table Columns
            String query = String.format("Select * from " + tableName);
            PreparedStatement preparedStatement = connection.prepareStatement(query);
            logger.info("Fetching resultset for Query {}", query);
            preparedStatement.setMaxRows(0);
            rs = preparedStatement.executeQuery();
            rs.next();
            // Get Resultset metadata to get Column definitions
            ResultSetMetaData rsMetadata = rs.getMetaData();
            logger.info("Got resultset with column count {}", rsMetadata.getColumnCount());

            // Create a map of Colum index and Column name.
            Map<String, Integer> columnIndices = new HashMap<String, Integer>();
            for (int i = 1; i <= rsMetadata.getColumnCount(); i++) {
                String columnName = rsMetadata.getColumnName(i);
                columnIndices.put(columnName.toUpperCase(), i);
            }
            // Loop through all the field keys in columnRuleMap and verify that each of the filed has a valid
            // corresponding entry in the Table column list
            for (String columnNameUpperCase : columnRuleMap.keySet()) {
                RecordFieldTranslationRuleDTO mappingRuleDTO = columnRuleMap.get(columnNameUpperCase);
                logger.info("Validating rules for Stream Record field {}", mappingRuleDTO.getTargetColumn());
                if (!columnIndices.containsKey(columnNameUpperCase)) {
                    errors.add(String.format("The Stream record field \"%s\" does not have a corresponding field in db table \"%s\")",
                            mappingRuleDTO.getTargetColumn(), tableName));
                    continue;
                }
                int rsMdIndex = columnIndices.get(columnNameUpperCase);
                if (!mappingRuleDTO.getDataType() .equals(rsMetadata.getColumnTypeName(rsMdIndex))) {
                    errors.add(String.format("The Stream record field \"%s\" type \"%s\" does not match table column \"%s\" type \"%s\")",
                            mappingRuleDTO.getTargetColumn(), mappingRuleDTO.getDataType(),
                            rsMetadata.getColumnName(rsMdIndex), rsMetadata.getColumnTypeName(rsMdIndex)));
                }else{
                    // Grab the SQL Type code from Metadata for to be used for passing to QGM
                    mappingRuleDTO.setDataTypeCode(rsMetadata.getColumnType(rsMdIndex));
                }
                if (mappingRuleDTO.getPrecision() > rsMetadata.getPrecision(rsMdIndex)) {
                    errors.add(String.format("The Stream record field \"%s\" precision \"%s\" does not match table column \"%s\" precision \"%s\")",
                            mappingRuleDTO.getTargetColumn(), mappingRuleDTO.getPrecision(),
                            rsMetadata.getColumnName(rsMdIndex), rsMetadata.getPrecision(rsMdIndex)));
                }
                if (mappingRuleDTO.getScale() > rsMetadata.getScale(rsMdIndex)) {
                    errors.add(String.format("The Stream record field \"%s\" scale \"%s\" does not match table column \"%s\" scale \"%s\")",
                            mappingRuleDTO.getTargetColumn(), mappingRuleDTO.getScale(),
                            rsMetadata.getColumnName(rsMdIndex), rsMetadata.getScale(rsMdIndex)));
                }
                logger.info("Validated rules for Stream Record field {}", mappingRuleDTO.getTargetColumn());
            }
        } catch (SQLException sqlException) {
            sqlException.printStackTrace();
            logger.error("Unable to fetch table info", sqlException);
        } finally {
            try {
                if (rs != null) rs.close();
            } catch (SQLException sqlException) {
                logger.error("Failed to close connection");
            }
        }
        logger.info("Rule validation error count for table {} {}", tableName, errors.size());
        if (logger.isDebugEnabled()) {
            errors.stream().forEach(error -> logger.debug("validation fail - {}", error));
        }
        return errors;
    }

    public void verifyTable(TeradataConnectionConfDTO teradataConnectionConfDTO, TargetTableConfDTO tableConf) throws Exception, AssertionError {
        Connection connection = null;
        try {
            String tableName = tableConf.getTableName();

            Map<String, String> properties = new HashMap<>();
            properties.putAll(teradataConnectionConfDTO.getExtraConnectionProperties());
            properties.put("host",teradataConnectionConfDTO.getHost());
            properties.put("port",teradataConnectionConfDTO.getPort());
            properties.put("username",teradataConnectionConfDTO.getUsername());
            properties.put("password",teradataConnectionConfDTO.getPassword());
            properties.put("logmech",teradataConnectionConfDTO.getLogmech());
            connection = getJDBCConnection(properties);
            logger.info("Established Connection with TD DB @ {}", teradataConnectionConfDTO.getHost());
            assert checkTableExists(connection, tableName) : "Unable to list table " + tableName;
            logger.info("Verified table exists {}", tableName);
            //@TODO - Implement the column validation possibly in a specialized config validator class
//            List<String> ruleValidationErrors = checkTableColumns(connection, tableName, tableConf.getMappingRules());
//
//            if (ruleValidationErrors.size() > 0) {
//                logger.info("Rule Validation failed for table - " + tableName);
//                ruleValidationErrors.stream().forEach(error -> logger.info("\t " + error));
//                throw new InvalidConfigException("Failed to validate record mapping rules - " + ruleValidationErrors);
//            }

        } finally {
            if (connection!=null){
                try{
                    connection.close();
                    logger.info("Closed DB Connection");
                }catch (SQLException sqlException){
                    logger.warn("Failed to Close DB connection");
                }
            }
        }
    }
}
