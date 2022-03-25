package com.teradata.streams.mocks;

import com.teradata.streams.common.DBConnectionProvider;
import com.teradata.streams.common.constants.QueryConstants;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;

import static org.mockito.Mockito.*;

public class MockitoConnectionProvider implements DBConnectionProvider {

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
        Mockito.when(connection.prepareStatement(QueryConstants.GET_TABLES_BTEQ_QUERY)).thenReturn(psGetTablesQuery);
        Mockito.when(psGetTablesQuery.executeQuery()).thenReturn(tablesResultSet);
        Mockito.when(tablesResultSet.next()).thenReturn(true).thenReturn(false);
        Mockito.when(tablesResultSet.getString(1)).thenReturn("stream_server");

        PreparedStatement psCheckDbExists = Mockito.mock(PreparedStatement.class);
        ResultSet dbResultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(QueryConstants.CHECK_DATABASE_EXISTS_QUERY)).thenReturn(psCheckDbExists);
        Mockito.when(psCheckDbExists.executeQuery()).thenReturn(dbResultSet);
        Mockito.when(dbResultSet.next()).thenReturn(true).thenReturn(false);
        Mockito.when(dbResultSet.getString(1)).thenReturn("database");

        Mockito.when(connection.prepareStatement(ArgumentMatchers.startsWith("help"))).thenAnswer(arg -> {
            String[] tokens = arg.getArguments()[0].toString().split(" ");
            String tableName = tokens[tokens.length-1].split(".")[1];
            return lambdaMap.get(tableName).apply(tableName);
        });

        PreparedStatement indicesPs = Mockito.mock(PreparedStatement.class);
        ResultSet indicesResultSet = Mockito.mock(ResultSet.class);
        Mockito.when(connection.prepareStatement(ArgumentMatchers.contains("DBC.IndicesV"))).thenReturn(indicesPs);
        Mockito.when(indicesPs.executeQuery()).thenReturn(indicesResultSet);
        Mockito.when(indicesResultSet.next()).thenReturn(false);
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
