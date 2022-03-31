package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.constants.TeradataSQLEConstants;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.exceptions.ServiceException;
import com.teradata.streams.sitecoordinator.services.impl.metadata.KafkaMetadataService;
import com.teradata.streams.sitecoordinator.services.impl.metadata.SourceSystemMetadataFactory;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@ExtendWith(MockitoExtension.class)
class SystemMetadataServiceImplTest {

    @Spy
    @InjectMocks
    private SystemMetadataServiceImpl systemMetadataService;

    @Mock
    private KafkaMetadataService kafkaMetadataService;

    @Mock
    private SourceSystemMetadataFactory systemMetadataFactory;

    @MockBean
    private TDSqleDataSourceImpl tdSqleDataSource;

    String base64EncodedCreds;
    @BeforeEach
    public void setup() {
        base64EncodedCreds = "eyJ1c2VybmFtZSI6IjVZWkwyVEVTTEtKV0o0SUkiLCJwYXNzd29yZCI6InpHZlBJcThxd1NkbU96ZEpERXB1UnRDNnBtYmJEYXU1M253akJWeG9peEt1U0trV0FXVGQwMHZucTlRRlp0eFQifQ==";
        MockitoAnnotations.openMocks(this);
    }

    @Test
    public void testGetTables_databaseExistsWithTwoTables_shouldReturnListOfTables() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

        when(mockResultSet.next())
                .thenReturn(true) // database exists in databaseExists()
                .thenReturn(true) // table row in executeGetTablesQuery()
                .thenReturn(true) // table row in executeGetTablesQuery()
                .thenReturn(false); // no more rows in executeGetTablesQuery()

        when(mockResultSet.getString(1))
                .thenReturn("EMPLOYEE") // database name
                .thenReturn("table1") // table name
                .thenReturn("table2"); // table name

        // Execute
        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                "test_database", TeradataSQLEConstants.AccessRight.INSERT, tableKindList);

        // Verify
        Assertions.assertEquals("table1", tables.get(0));
        Assertions.assertEquals("table2", tables.get(1));

        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets
        verify(mockPreparedStatement, times(2)).close();
        verify(mockResultSet, times(2)).close();

        verify(mockConnection, times(1)).close();
    }

    @Test
    public void testGetTables_oneTableKind_shouldReturnListOfTables() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(TeradataSQLEConstants.TableKind.FOREIGN_SERVER_OBJECT);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

        when(mockResultSet.next())
                .thenReturn(true) // database exists in databaseExists()
                .thenReturn(true) // table row in executeGetTablesQuery()
                .thenReturn(true) // table row in executeGetTablesQuery()
                .thenReturn(false); // no more rows in executeGetTablesQuery()

        when(mockResultSet.getString(1))
                .thenReturn("EMPLOYEE") // database name
                .thenReturn("table1") // table name
                .thenReturn("table2"); // table name

        // Execute
        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                "test_database", TeradataSQLEConstants.AccessRight.INSERT, tableKindList);

        // Verify
        Assertions.assertEquals("table1", tables.get(0));
        Assertions.assertEquals("table2", tables.get(1));

        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets
        verify(mockPreparedStatement, times(2)).close();
        verify(mockResultSet, times(2)).close();

        verify(mockConnection, times(1)).close();
    }


    @Test
    public void testGetTables_databaseDoesNotExist_shouldThrowResourceNotFoundException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

        when(mockResultSet.next())
                .thenReturn(false); // no more rows in databaseExists()

        // Execute and verify
        Exception ex = assertThrows(ResourceNotFoundException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT, tableKindList));

        Assertions.assertEquals("Database - test_database does not exist or the database user " +
                "may not have INSERT access to it.", ex.getMessage());

        // close CHECK_DATABASE_EXISTS_QUERY statements, result sets
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();

        verify(mockConnection, times(1)).close();
    }

    @Test
    public void testGetTopics_shouldReturnListOfTopics() throws InvalidConfigException, IOException {
        // Setup
        when(systemMetadataFactory.getMetadataService("KAFKA")).thenReturn(kafkaMetadataService);
        when(kafkaMetadataService.getTopics(anyString(), any())).thenReturn(getDummyListOfTopics());

        // Execute
        List<String> topics = systemMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams());

        // Verify
        Assertions.assertEquals(2, topics.size());
    }

    @Test
    public void testGetTopics_missingType_shouldThrowBadRequest() throws InvalidConfigException, IOException {
        // Execute and Verify
        Map<String, String> map = getDummyQueryParams();
        map.put("type", null);
        assertThrows(InvalidRequestException.class, ()->systemMetadataService.getTopics(base64EncodedCreds, map));
    }

    @Test
    public void testGetTables_databaseExistsWithNoTables_shouldReturnEmptyList() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next())
                .thenReturn(true) // database exists in databaseExists()
                .thenReturn(false); // no more rows in executeGetTablesQuery()

        when(mockResultSet.getString(1))
                .thenReturn("EMPLOYEE"); // database name

        // Execute
        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                tableKindList);

        Assertions.assertTrue(tables.isEmpty());
        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets and
        verify(mockPreparedStatement, times(2)).close();
        verify(mockResultSet, times(2)).close();

        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_invalidCredentials_shouldThrowAccessDeniedException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException("[Teradata Database] [TeraJDBC 17.00.00.03] [Error 8017] " +
                        "[SQLState 28000] The UserId, Password or Account is invalid."));

        // Execute and verify
        Exception ex = assertThrows(BadCredentialsException.class,
                () ->   systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT, tableKindList));

        Assertions.assertEquals("The Teradata SQLE Database UserId, Password or Account is invalid.",
                ex.getMessage());

    }

    @Test
    public void testGetTables_invalidHost_shouldInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException(
                        "[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1000] [SQLState 08S01] " +
                                "Login failure for Connection java.net.NoRouteToHostException: No route to host (Host unreachable) "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());

    }

    @Test
    public void testGetTables_invalidPort_shouldThrowInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(
                        new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1277] [SQLState 08S01]" +
                                " Login timeout for Connection java.net.SocketTimeoutException: connect timed out  "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());

    }

    @Test
    public void testGetTables_checkDatabaseExistsQueryFails_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenThrow(new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00" +
                ".00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter"));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("An error occurred while executing query to check if database - test_database exists. Error is [Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter",
                ex.getMessage());

        verify(mockPreparedStatement, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_databaseExistsButGetTablesQueryFails_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery())
                .thenReturn(mockResultSet)
                .thenThrow(new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00" +
                        ".00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter"));

        when(mockResultSet.next())
                .thenReturn(true); // database exists in databaseExists()

        when(mockResultSet.getString(1))
                .thenReturn("EMPLOYEE"); // database name

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("An error occurred while fetching list of tables in database test_database. Error: [Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter",
                ex.getMessage());

        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets and
        verify(mockPreparedStatement, times(2)).close();
        verify(mockResultSet, times(1)).close();

        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_databaseExistsButCouldNotReadColumnFromGetTablesResult_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

        when(mockResultSet.next())
                .thenReturn(true) // database exists in databaseExists()
                .thenReturn(true) // table row in executeGetTablesQuery()
                .thenReturn(false); // no more rows in executeGetTablesQuery()

        when(mockResultSet.getString(1))
                .thenReturn("EMPLOYEE") // database name
                .thenThrow(new SQLException("Invalid column index."));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("An error occurred while fetching list of tables in database test_database. Error: Invalid column index.",
                ex.getMessage());

        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets and
        verify(mockPreparedStatement, times(2)).close();
        verify(mockResultSet, times(2)).close();

        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_couldNotReadColumnFromCheckDatabaseExistsQueryResult_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        List<TeradataSQLEConstants.TableKind> tableKindList = List.of(
                TeradataSQLEConstants.TableKind.TABLE_WITH_NO_PARTITION_OR_PI,
                TeradataSQLEConstants.TableKind.TABLE_WITH_PARTITION_OR_PI_OR_BOTH);

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);

        when(mockResultSet.next())
                .thenReturn(true); // database exists in databaseExists()

        when(mockResultSet.getString(1))
                .thenThrow(new SQLException("Invalid column index."));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database", TeradataSQLEConstants.AccessRight.INSERT,
                        tableKindList));

        Assertions.assertEquals("An error occurred while executing query to check if database - test_database exists. Error is Invalid column index.",
                ex.getMessage());

        // close GET_TABLES_BTEQ_QUERY and CHECK_DATABASE_EXISTS_QUERY statements, result sets and
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();

        verify(mockConnection, times(1)).close();

    }

    private List<String> getDummyListOfTopics() {
        List<String> topics = new ArrayList<>();
        topics.add("topic1");
        topics.add("topic2");

        return topics;
    }

    private Map<String, String> getDummyQueryParams() {
        Map<String, String> queryParamsMap = new HashMap<>();
        queryParamsMap.put("bootstrap_servers", "example.com:9092");
        queryParamsMap.put("system_name", "kafka-system");
        queryParamsMap.put("type", "KAFKA");

        return queryParamsMap;
    }

    @Test
    public void testGetDatabases_resultSetContainsRows_shouldReturnListOfDatabases() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        when(mockResultSet.getString(1)).thenReturn("database1").thenReturn("database2");

        // Execute
        List< String > tables =
                systemMetadataService.getSqleDatabases(teradataConnectionConfDTO);

        // Verify
        Assertions.assertEquals("database1", tables.get(0));
        Assertions.assertEquals("database2", tables.get(1));
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();
    }

    @Test
    public void testGetDatabases_resultSetHasEmptyRows_shouldReturnEmptyList() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(false);

        // Execute
        List<String> tables = systemMetadataService.getSqleDatabases(teradataConnectionConfDTO);

        Assertions.assertTrue(tables.isEmpty());
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();
    }

    @Test
    public void testGetDatabases_invalidCredentials_shouldThrowBadCredentialsException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("1025");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException("[Teradata Database] [TeraJDBC 17.00.00.03] [Error 8017] " +
                        "[SQLState 28000] The UserId, Password or Account is invalid."));

        // Execute and verify
        Exception ex = assertThrows(BadCredentialsException.class,
                () -> systemMetadataService.getSqleDatabases(teradataConnectionConfDTO));

        Assertions.assertEquals("The Teradata SQLE Database UserId, Password or Account is invalid.",
                ex.getMessage());

    }

    @Test
    public void testGetDatabases_invalidHost_shouldInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException(
                        "[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1000] [SQLState 08S01] " +
                                "Login failure for Connection java.net.NoRouteToHostException: No route to host (Host unreachable) "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleDatabases(teradataConnectionConfDTO));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());


    }

    @Test
    public void testGetDatabases_invalidPort_shouldThrowInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(
                        new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1277] [SQLState 08S01]" +
                                " Login timeout for Connection java.net.SocketTimeoutException: connect timed out  "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleDatabases(teradataConnectionConfDTO));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());

    }

    @Test
    public void testGetDatabases_executeQueryFails_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenThrow(new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00" +
                ".00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter"));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleDatabases(teradataConnectionConfDTO));

        Assertions.assertEquals("An error occurred while fetching list of databases for user: test_username. Error: [Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter",
                ex.getMessage());

        verify(mockPreparedStatement, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetDatabases_couldNotReadColumn_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = getMockTeradataConnectionConfDTO("102");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true).thenReturn(false);
        when(mockResultSet.getString(1)).thenThrow(new SQLException("Invalid column index."));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleDatabases(teradataConnectionConfDTO));

        Assertions.assertEquals("An error occurred while fetching list of databases for user: test_username. Error: Invalid column index.",
                ex.getMessage());

        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    private TeradataConnectionConfDTO getMockTeradataConnectionConfDTO(String port) {
        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort(port);
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");
        return teradataConnectionConfDTO;
    }
}
