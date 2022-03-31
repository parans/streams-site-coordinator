package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.common.constants.QueryConstants;
import com.teradata.streams.sitecoordinator.constants.TDSqleDataSourceErrors;
import com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.ServiceException;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.TDSqleDataSource;
import com.teradata.streams.sitecoordinator.services.impl.metadata.SourceSystemMetadataFactory;
import com.teradata.streams.sitecoordinator.services.impl.metadata.SourceSystemMetadataService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class SystemMetadataServiceImpl implements SystemMetadataService {
    private static final Logger logger = LoggerFactory.getLogger(SystemMetadataServiceImpl.class);

    @Autowired
    SourceSystemMetadataFactory sourceSystemMetadataFactory;


    // TODO: Refactor DatabaseConnectionPoolImpl to reuse it here and remove TDSqleDataSource.
    @Autowired
    private TDSqleDataSource tdSqleDataSource;

    @Override
    public List<String> getSqleTables(TeradataConnectionConfDTO connectionConf, String databaseName,
                                      TeradataSQLEConstants.AccessRight accessRight,
                                      List<TeradataSQLEConstants.TableKind> tableKinds) {
        logger.debug("getSqleTables() - begin");
        List<String> tables = new ArrayList<>();
        String username = connectionConf.getUsername();

        logger.trace("getSqleTables() - getting db connection");
        try (Connection connection = tdSqleDataSource.getFreshConnection(connectionConf)) {
            if (!databaseExists(username, databaseName, accessRight, connection)) {
                String errorMessage = MessageFormat.format("Database - {0} does not exist or the database user may " +
                        "not have {1} access to it.", databaseName, accessRight);
                logger.error(errorMessage);
                throw new ResourceNotFoundException(errorMessage);
            }

            executeGetTablesQuery(connection, connectionConf, accessRight, tableKinds, databaseName, tables);

        } catch (SQLException ex) {
            logger.warn("getSqleTables() - reason: {}", ex.getMessage());
            logger.debug("getSqleTables() - ", ex);

            handleConnectionErrors(ex.getMessage(), ex);
        }

        return tables;
    }

    private void executeGetTablesQuery(Connection connection, TeradataConnectionConfDTO connectionConf,
                                       TeradataSQLEConstants.AccessRight accessRight,
                                       List<TeradataSQLEConstants.TableKind> tableKinds,
                                       String databaseName, List<String> tables) throws SQLException {

        String getTablesQuery = QueryConstants.GET_TABLES_BTEQ_QUERY;
        String concatenatedTableKinds = getConcatenatedTableKinds(tableKinds);

        // replacing the IN clause because Teradata SQL Engine does not support bind variables in that part of the query
        getTablesQuery = getTablesQuery.replace("tv.TableKind IN (?)",
                "tv.TableKind IN " + concatenatedTableKinds);

        logger.debug("Updated query for get tables with table kinds: {}", getTablesQuery);

        try (PreparedStatement statement = connection.prepareStatement(getTablesQuery)) {
            String userName = connectionConf.getUsername();

            statement.setString(1, userName);
            statement.setString(2, databaseName);
            statement.setString(3, accessRight.code());
            statement.setString(4, databaseName);

            statement.setString(5, databaseName);
            statement.setString(6, userName);
            statement.setString(7, accessRight.code());

            statement.setString(8, userName);
            statement.setString(9, accessRight.code());
            statement.setString(10, databaseName);

            logger.trace("executeGetTablesQuery() - executing query");
            try (ResultSet resultSet = statement.executeQuery()) {
                logger.trace("executeGetTablesQuery() - got result set");

                logger.trace("executeGetTablesQuery() - Reading table names");
                while (resultSet.next()) {
                    tables.add(resultSet.getString(1).trim());
                }
            }

            logger.info("Found {} tables in the database: {} for the user", tables.size(), databaseName);
        } catch (SQLException ex) {
            String errorMessage = MessageFormat.format("An error occurred while fetching list of tables in " +
                    "database {0}. Error: {1}", databaseName, ex.getMessage());
            logger.warn("executeGetTablesQuery() - reason: {}", ex.getMessage());
            logger.debug("executeGetTablesQuery() - ", ex);

            throw new ServiceException(errorMessage);
        }
    }

    private String getConcatenatedTableKinds(List<TeradataSQLEConstants.TableKind> tableKindList) {
        return tableKindList.stream()
                .map(tableKind -> String.format("'%s'", tableKind.code()))
                .collect(Collectors.joining(",", "(", ")" ));
    }

    private void handleConnectionErrors(String teraJDBCErrorMessage, Throwable ex) {
        if (teraJDBCErrorMessage.contains(TDSqleDataSourceErrors.INVALID_LOGIN_CREDENTIALS.errorCode())) {
            throw new BadCredentialsException("The Teradata SQLE Database UserId, Password or Account is invalid.");
        }

        if (teraJDBCErrorMessage.contains(TDSqleDataSourceErrors.HOST_UNREACHABLE.errorCode()) ||
                teraJDBCErrorMessage.contains(TDSqleDataSourceErrors.LOGIN_TIMEOUT.errorCode())) {
            throw new InvalidRequestException("Could not connect to Teradata SQLE database. Invalid server/port.", ex);
        }

        throw new ServiceException("Error occurred while connecting to Teradata SQLE database. Please check the " +
                "connection details provided in the request and try again. Error: " +  ex.getMessage());

    }

    public List<String> getTopics(String credentials, Map<String, String> queryParamsMap)
            throws InvalidConfigException, IOException {
        String type = queryParamsMap.get("type");

        if (type == null) {
            String errorMessage = "System type is missing";
            logger.error(errorMessage);
            throw new InvalidRequestException(errorMessage, null);
        }

        SourceSystemMetadataService sourceSystemMetadataService = sourceSystemMetadataFactory.getMetadataService(type);
        return sourceSystemMetadataService.getTopics(credentials, queryParamsMap);
    }

    @Override
    public List<String> getSqleDatabases(TeradataConnectionConfDTO teradataConnectionConf) {
        logger.trace("getSqleDatabases() - begin");

        String username = teradataConnectionConf.getUsername();
        List<String> databases = new ArrayList<>();
        try (Connection connection = tdSqleDataSource.getFreshConnection(teradataConnectionConf)) {
            executeGetDatabasesQuery(username, databases, connection);
        } catch (SQLException ex) {
            logger.warn("getSqleDatabases() - reason: {}", ex.getMessage());
            logger.debug("getSqleDatabases() - ", ex);

            handleConnectionErrors(ex.getMessage(), ex);
        }

        return databases;
    }

    private void executeGetDatabasesQuery(String username, List<String> databases, Connection connection)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(QueryConstants.GET_DATABASES_QUERY)) {
            statement.setString(1, username);
            statement.setString(2, username);

            logger.trace("executeGetDatabasesQuery() - executing query");
            try (ResultSet rs = statement.executeQuery()) {
                logger.trace("executeGetDatabasesQuery() - got query result set, extracting database names");

                while (rs.next()) {
                    databases.add(rs.getString(1).trim());
                }
            }
        } catch (SQLException ex) {
            String errorMessage = MessageFormat.format("An error occurred while fetching list of databases for " +
                    "user: {0}. Error: {1}", username, ex.getMessage());
            logger.error("executeGetDatabasesQuery() - exception: {0}", ex);

            throw new ServiceException(errorMessage);
        }
    }

    private boolean databaseExists(String username, String databaseName,
                                   TeradataSQLEConstants.AccessRight accessRight,
                                   Connection connection)
            throws SQLException {
        logger.info("databaseExists() - checking if database - {} exists and if user - {} has {} access to it.",
                databaseName, username, accessRight);

        try (PreparedStatement statement = connection.prepareStatement(QueryConstants.CHECK_DATABASE_EXISTS_QUERY)) {
            statement.setString(1, username);
            statement.setString(2, accessRight.code());
            statement.setString(3, username);
            statement.setString(4, accessRight.code());
            statement.setString(5, databaseName);

            boolean databaseExists = false;
            logger.trace("databaseExists() - executing query");
            try (ResultSet rs = statement.executeQuery()) {
                logger.trace("databaseExists() - got query result set.");

                if (rs.next()) {
                    String databaseNameColumnValue = rs.getString(1).trim();

                    logger.info("Found database - {}", databaseNameColumnValue);
                    databaseExists = true;
                }
            }
            return databaseExists;
        } catch (SQLException ex) {
            String errorMessage = MessageFormat.format("An error occurred while executing query to check if database " +
                    "- {0} exists. Error is {1}", databaseName, ex.getMessage());
            logger.error("databaseExists() - exception: {0}", ex);

            throw new ServiceException(errorMessage);
        }
    }
}
