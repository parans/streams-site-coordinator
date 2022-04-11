package com.teradata.streams.mocks;

import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.common.constants.QueryConstants;
import com.teradata.streams.mocks.utils.SimpleHttpUtil;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import java.util.logging.Logger;

public class MockitoConnectionProvider implements DBConnectionProvider {

    private static final Logger logger = Logger.getLogger(MockitoConnectionProvider.class.getName());

    Map<String, Function<String, PreparedStatement>> lambdaMap;

    public MockitoConnectionProvider() {
        lambdaMap = new HashMap<>();
        init();
    }

    public void init() {
        lambdaMap.put("tb1", new MockResultSetStandardTable());
        lambdaMap.put("tb2", new MockResultSetStandardTable());
        lambdaMap.put("tb3", new MockResultSetStandardTable());
        lambdaMap.put("tb4", new MockResultSetStandardTable());
    }


    private void initialize(Connection connection) throws SQLException {
        PreparedStatement psGetTablesQuery = Mockito.mock(PreparedStatement.class);
        ResultSet tablesResultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(ArgumentMatchers.contains("\"DBC\".TablesV"))).thenReturn(psGetTablesQuery);
        Mockito.when(psGetTablesQuery.executeQuery()).thenReturn(tablesResultSet);
        Mockito.when(tablesResultSet.next()).thenReturn(true).thenReturn(false);
        Mockito.when(tablesResultSet.getString(1)).thenReturn("stream_server");

        PreparedStatement psCheckDbExists = Mockito.mock(PreparedStatement.class);
        ResultSet dbResultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(QueryConstants.CHECK_DATABASE_EXISTS_QUERY)).thenReturn(psCheckDbExists);
        Mockito.when(psCheckDbExists.executeQuery()).thenReturn(dbResultSet);
        Mockito.when(dbResultSet.next()).thenReturn(true).thenReturn(false);
        Mockito.when(dbResultSet.getString(1)).thenReturn("database");

        logger.info("Initializing mocks for help table");
        Mockito.when(connection.prepareStatement(ArgumentMatchers.startsWith("help"))).thenAnswer(arg -> {
            String[] tokens = arg.getArguments()[0].toString().split(" ");
            String tableName = tokens[tokens.length-1].split("\\.")[1];
            tableName = tableName.replaceAll("^\"|\"$", "");
            return lambdaMap.get(tableName).apply(tableName);
        });

        PreparedStatement indicesPs = Mockito.mock(PreparedStatement.class);
        ResultSet indicesResultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(ArgumentMatchers.contains("DBC.IndicesV"))).thenReturn(indicesPs);
        Mockito.when(indicesPs.executeQuery()).thenReturn(indicesResultSet);
        Mockito.when(indicesResultSet.next()).thenReturn(false);
        logger.info("Done initializing mocks");
    }

    @Override
    public Connection getConnection(String url) throws SQLException {
        Connection connection = Mockito.mock(Connection.class);
        initialize(connection);
        return connection;
    }

    @Override
    public Connection getConnection(String url, String username, String password) throws SQLException {
        Connection connection = Mockito.mock(Connection.class);
        initialize(connection);
        return connection;
    }
}
