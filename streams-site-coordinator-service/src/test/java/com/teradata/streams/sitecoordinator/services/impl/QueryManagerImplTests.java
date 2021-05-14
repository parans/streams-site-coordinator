package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.IngestExecutionException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
//import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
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
        dataIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals( -100, stream.getStreamStatus().getReadyForIngestRecordCount().get());
    }

    @Test
    public void testErrorQueryManagerImplExecute() throws InvalidConfigException, IOException, IngestExecutionException, SQLException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        Connection connection = Mockito.mock(Connection.class);
        PreparedStatement preparedStatement = Mockito.mock(PreparedStatement.class);
        when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
        when(preparedStatement.executeUpdate()).thenReturn(100);
        errorIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals( -100, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
    }

    @Test
    public void testDataQueryManagerImplInvalidConnection() throws IOException, InvalidConfigException, IngestExecutionException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        dataIngestQueryManager.executeIngestQuery(stream, null);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(1, stream.getStreamStatus().getIngestRetryFailureCount().get());
    }

    @Test
    public void testErrorQueryManagerImplInvalidConnection() throws IOException, InvalidConfigException, IngestExecutionException {
        StreamResource stream = MockModels.getInstance().getStreamWithPlan();
        siteManager.registerStream(stream);
        stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
        errorIngestQueryManager.executeIngestQuery(stream, null);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(1, stream.getStreamStatus().getIngestRetryFailureCount().get());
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
        dataIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(1, stream.getStreamStatus().getIngestRetryFailureCount().get());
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
        errorIngestQueryManager.executeIngestQuery(stream, connection);
        assertEquals(StreamStatus.STATE.ACTIVE, stream.getStreamStatus().getCurrentState().get());
        assertEquals(1, stream.getStreamStatus().getIngestRetryFailureCount().get());
    }
}
