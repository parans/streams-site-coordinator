package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;

import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.exceptions.ServiceException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.MockitoAnnotations;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.test.context.ActiveProfiles;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;

import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
class SystemMetadataServiceImplTest {

    @InjectMocks
    private SystemMetadataServiceImpl systemMetadataService;

    @MockBean
    private TDSqleDataSourceImpl tdSqleDataSource;

    @BeforeEach
    public void setup() {
        MockitoAnnotations.openMocks(this);
    }


    @Test
    public void testGetTables_resultSetContainsRows_shouldReturnListOfTables() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("1025");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true).thenReturn(true).thenReturn(false);
        when(mockResultSet.getString(1)).thenReturn("table1").thenReturn("table2");

        // Execute
        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO, "test_database");

        Assertions.assertEquals("table1", tables.get(0));
        Assertions.assertEquals("table2", tables.get(1));
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_resultSetHasEmptyRows_shouldReturnListOfTables() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("1025");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(false);

        // Execute
        List<String> tables = systemMetadataService.getSqleTables(teradataConnectionConfDTO, "test_database");

        Assertions.assertTrue(tables.isEmpty());
        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_invalidCredentials_shouldThrowAccessDeniedException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("1025");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException("[Teradata Database] [TeraJDBC 17.00.00.03] [Error 8017] " +
                        "[SQLState 28000] The UserId, Password or Account is invalid."));

        // Execute and verify
        Exception ex = assertThrows(BadCredentialsException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database"));

        Assertions.assertEquals("The UserId, Password or Account is invalid.", ex.getMessage());

    }

    @Test
    public void testGetTables_invalidHost_shouldInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("102");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(new SQLException(
                        "[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1000] [SQLState 08S01] " +
                                "Login failure for Connection java.net.NoRouteToHostException: No route to host (Host unreachable) "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database"));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());

    }

    @Test
    public void testGetTables_invalidPort_shouldThrowInvalidRequestException() throws Exception {
        // Setup
        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("102");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any()))
                .thenThrow(
                        new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00.00.03] [Error 1277] [SQLState 08S01]" +
                                " Login timeout for Connection java.net.SocketTimeoutException: connect timed out  "));

        // Execute and verify
        Exception ex = assertThrows(InvalidRequestException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database"));

        Assertions.assertEquals("Could not connect to Teradata SQLE database. Invalid server/port.", ex.getMessage());

    }

    @Test
    public void testGetTables_executeQueryFails_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("102");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenThrow(new SQLException("[Teradata JDBC Driver] [TeraJDBC 17.00" +
                ".00.03] [Error 9134] [SQLState 08S01] Cannot bind parameter"));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database"));

        Assertions.assertEquals("An error occurred while fetching list of tables in database test_database.",
                ex.getMessage());

        verify(mockPreparedStatement, times(1)).close();
        verify(mockConnection, times(1)).close();

    }

    @Test
    public void testGetTables_couldNotReadColumn_shouldThrowServiceException() throws Exception {
        // Setup
        Connection mockConnection = mock(Connection.class);
        PreparedStatement mockPreparedStatement = spy(PreparedStatement.class);
        ResultSet mockResultSet = mock(ResultSet.class);

        TeradataConnectionConfDTO teradataConnectionConfDTO = new TeradataConnectionConfDTO();
        teradataConnectionConfDTO.setHost("mockip");
        teradataConnectionConfDTO.setPort("102");
        teradataConnectionConfDTO.setLogmech("TD2");
        teradataConnectionConfDTO.setUsername("test_username");
        teradataConnectionConfDTO.setPassword("test_password");

        when(tdSqleDataSource.getFreshConnection(any())).thenReturn(mockConnection);
        when(mockConnection.prepareStatement(any())).thenReturn(mockPreparedStatement);
        when(mockPreparedStatement.executeQuery()).thenReturn(mockResultSet);
        when(mockResultSet.next()).thenReturn(true).thenReturn(false);
        when(mockResultSet.getString(1)).thenThrow(new SQLException("Invalid column index."));

        // Execute and verify
        Exception ex = assertThrows(ServiceException.class,
                () -> systemMetadataService.getSqleTables(teradataConnectionConfDTO,
                        "test_database"));

        Assertions.assertEquals("An error occurred while fetching list of tables in database test_database.",
                ex.getMessage());

        verify(mockPreparedStatement, times(1)).close();
        verify(mockResultSet, times(1)).close();
        verify(mockConnection, times(1)).close();

    }
}
