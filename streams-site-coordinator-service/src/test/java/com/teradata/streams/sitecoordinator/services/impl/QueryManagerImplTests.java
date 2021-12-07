package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.IngestQueryStatus;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class QueryManagerImplTests {

    @Autowired
    private DataIngestQueryManagerImpl dataIngestQueryManager;

    @Autowired
    private ErrorIngestQueryManagerImpl errorIngestQueryManager;

    @Autowired
    StreamManagerImpl streamManager;

    @Autowired
    SiteManager siteManager;

    @Test
    public void testDataQueryManagerImplExecute() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenReturn(100);
        assertEquals( 100, dataIngestQueryManager.executeIngestQuery(stream, connection).getIngestCount());
    }

    @Test
    public void testErrorQueryManagerImplExecute() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenReturn(100);
        assertEquals( 100, errorIngestQueryManager.executeIngestQuery(stream, connection).getIngestCount());
    }

    @Test
    public void testDataQueryManagerImplInvalidConnection() throws IOException, InvalidConfigException, IngestExecutionException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        IngestQueryStatus status = dataIngestQueryManager.executeIngestQuery(stream, null);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(StreamRuntimeError.CONNECTION_ERROR, status.getRuntimeError());
    }

    @Test
    public void testErrorQueryManagerImplInvalidConnection() throws IOException, InvalidConfigException, IngestExecutionException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        IngestQueryStatus status = errorIngestQueryManager.executeIngestQuery(stream, null);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(StreamRuntimeError.CONNECTION_ERROR, status.getRuntimeError());
    }

    @Test
    public void testDataQueryManagerImplIngestExecutionException() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenThrow(new SQLException("Invalid character in data"));
        IngestQueryStatus status = dataIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals(StreamRuntimeError.INGEST_ERROR, status.getRuntimeError());
    }

    @Test
    public void testDataQueryManagerImplIngestTimoutException() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenThrow(new SQLException("Invalid character in data", "test", 802));
        IngestQueryStatus status = dataIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals(StreamRuntimeError.RETRYABLE_INGEST_ERROR, status.getRuntimeError());
    }

    @Test
    public void testErrorQueryManagerImplIngestExecutionException() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenThrow(new SQLException("Invalid character in data"));
        IngestQueryStatus status = errorIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals(StreamRuntimeError.INGEST_ERROR, status.getRuntimeError());
    }
}
