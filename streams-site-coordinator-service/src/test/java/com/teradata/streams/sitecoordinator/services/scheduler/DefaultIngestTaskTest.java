package com.teradata.streams.sitecoordinator.services.scheduler;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.sql.Connection;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.StreamRuntimeError;
import com.teradata.streams.sitecoordinator.models.IngestQueryStatus;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.StreamManager;
import com.teradata.streams.sitecoordinator.services.impl.DataIngestQueryManagerImpl;
import com.teradata.streams.sitecoordinator.services.impl.ErrorIngestQueryManagerImpl;
import com.teradata.streams.sitecoordinator.services.impl.NoopCoordinatorManagerService;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DataIngestQueryManager;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask.IngestTaskStatus;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class DefaultIngestTaskTest {

    DataIngestQueryManager dqm ;
    Stream stream;
    DefaultIngestTask ingestTask;
    CoordinatorManagerService coordinatorManagerService;
    StreamManager streamManager;
    DataIngestQueryManagerImpl dataIngestQM;
    ErrorIngestQueryManagerImpl errorIngestQM;
    RecordBatchTunerService recordBatchTunerService;

    private class MockIngestTask extends DefaultIngestTask {

        public MockIngestTask(Stream stream, StreamManager streamManager, CoordinatorManagerService coordinatorManagerService) {
            super(stream, streamManager, coordinatorManagerService, recordBatchTunerService);
            dataIngestQM = mock(DataIngestQueryManagerImpl.class);
            errorIngestQM = mock(ErrorIngestQueryManagerImpl.class);
        }

        protected List<DataIngestQueryManager> queryManagers(Stream stream) {
            List<DataIngestQueryManager> qml =  super.queryManagers(stream);
            qml.clear();
            if(stream.getStreamStatus().isDataRecordsAvailableToIngest())
                qml.add(dataIngestQM);
            if(stream.getStreamStatus().isErrorRecordsAvailableToIngest())
                qml.add(errorIngestQM);
            return qml;
        }
    }

    @BeforeEach
    void setup() {
        dqm = mock(DataIngestQueryManager.class);
        stream = mock(Stream.class);
        coordinatorManagerService = new NoopCoordinatorManagerService();
        streamManager = mock(StreamManager.class);
        recordBatchTunerService = mock(RecordBatchTunerServiceImpl.class);
    }
    
    @Test
    public void testIngestTaskParams() {
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        assertEquals(IngestTaskStatus.WAITING, ingestTask.getIngestTaskStatus());
        
        ingestTask.adjustSchedulingCriteria();
        assertTrue(ingestTask.schedulingCriteria()>=(System.currentTimeMillis() + 500));
        
        ingestTask.setTaskStatus(IngestTaskStatus.READY);
        assertEquals(IngestTaskStatus.READY, ingestTask.getIngestTaskStatus());
        
        ingestTask.setTaskStatus(IngestTaskStatus.RUNNING);
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        
        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.READY);
        });
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        assertEquals(5, ingestTask.readySignalCount());
        
        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        });
        assertTrue(ingestTask.isTerminated());

        ingestTask.taskStatus.set(IngestTaskStatus.WAITING);

        IntStream.range(0, 5).forEach(i -> {
            ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        });
        assertEquals(IngestTaskStatus.TERMINATE, ingestTask.getIngestTaskStatus());
    }
    
    @Test
    public void testIngestTaskError() {
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
        ingestTask.setTaskStatus(IngestTaskStatus.READY);
        assertEquals(IngestTaskStatus.READY, ingestTask.getIngestTaskStatus());
        ingestTask.setTaskStatus(IngestTaskStatus.RUNNING);
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.WAITING));
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED));
    }

    @Test
    public void testIngestTaskBlockAndUnblock() {
        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        ingestTask.setTaskStatus(IngestTaskStatus.READY);
        assertEquals(IngestTaskStatus.READY, ingestTask.getIngestTaskStatus());
        ingestTask.setTaskStatus(IngestTaskStatus.RUNNING);
        assertEquals(IngestTaskStatus.RUNNING, ingestTask.getIngestTaskStatus());
        ingestTask.taskStatus.set(IngestTaskStatus.WAITING);
        ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED);
        ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED);
        assertEquals(IngestTaskStatus.BLOCKED, ingestTask.getIngestTaskStatus());
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.READY));
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
        ingestTask.setTaskStatus(IngestTaskStatus.WAITING);
        assertEquals(IngestTaskStatus.WAITING, ingestTask.getIngestTaskStatus());
        ingestTask.setTaskStatus(IngestTaskStatus.BLOCKED);
        assertEquals(IngestTaskStatus.BLOCKED, ingestTask.getIngestTaskStatus());
        ingestTask.setTaskStatus(IngestTaskStatus.TERMINATE);
        assertEquals(IngestTaskStatus.TERMINATE, ingestTask.getIngestTaskStatus());
    }

    @Test
    public void testIngestTaskExecute() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(10);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        ingestTask.execute(connection);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlip() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(0);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(10);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        ingestTask.execute(connection);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testIngestTaskExecuteFlipError() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(0);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, null, ""));
        ingestTask.execute(connection);
        assertThrows(InvalidStateException.class, () -> ingestTask.setTaskStatus(IngestTaskStatus.RUNNING));
    }

    @Test
    public void testReconcileOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        Map<String, String> errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");
        errorOffsets.put("1", "0");

        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);


        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("0", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileDataOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("21", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileDataOffsetsMismatch() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                mock(RecordBatchTunerServiceImpl.class));
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("21", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileNoOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        offsetList.add(dataOffsets);

        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals(null, reportedOffsets.get("0"));
        assertEquals(null, reportedOffsets.get("1"));
    }

    @Test
    public void testReconcileOffsetsFlow() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "10");
        stream.getStreamStatus().updateOffset("1", "50");

        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(2, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(2, null, ""));
        ingestTask.execute(connection);
        Map<String, String> ingestedOffsets = stream.getStreamStatus().getCurrentIngestedOffsets();
        assertEquals(2, ingestedOffsets.size());
        assertEquals("10", ingestedOffsets.get("0"));
        assertEquals("50", ingestedOffsets.get("1"));
    }

    @Test
    public void testReconcileOffsetsEmptyOffsetsFlow() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "null");
        stream.getStreamStatus().updateOffset("1", "null");

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(2, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(2, null, ""));
        ingestTask.execute(connection);
        verify(streamManager, times(1))
                .handleStreamError(stream, StreamRuntimeError.UNCHECKED_ERROR, "");
    }

    @Test
    public void testReconcileInvalidOffsets() throws IOException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("0", "21");
        dataOffsets.put("1", "50");

        Map<String, String> errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");

        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);


        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));

        dataOffsets = new HashMap<>();
        dataOffsets.put("1", "50");
        dataOffsets.put("2", "5");

        errorOffsets = new HashMap<>();
        errorOffsets.put("0", "2");
        errorOffsets.put("3", "2");

        offsetList.clear();
        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);

        reportedOffsets = ingestTask.reconcileOffsets(offsetList);
        assertEquals("2", reportedOffsets.get("0"));
        assertEquals("50", reportedOffsets.get("1"));

        offsetList.clear();
        assertThrows(IllegalArgumentException.class, () -> ingestTask.reconcileOffsets(offsetList));
        assertThrows(IllegalArgumentException.class, () -> ingestTask.reconcileOffsets(null));
    }

    @Test
    public void testReconcileOffsetsNullOffsetsFlow() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(0);
        stream.getStreamStatus().updateOffset("0", null);
        stream.getStreamStatus().updateOffset("1", null);

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        ingestTask.execute(connection);
        Map<String, String> offsets = stream.getStreamStatus().getCurrentIngestedOffsets();
        assertNull(offsets.get("0"));
    }

    @Test
    public void testQueryExecuteError() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "null");
        stream.getStreamStatus().updateOffset("1", "null");

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(10, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, StreamRuntimeError.INGEST_ERROR, "Error 500"));
        ingestTask.execute(connection);
        verify(streamManager, times(1))
                .handleStreamError(stream, StreamRuntimeError.INGEST_ERROR, "Error 500");
        assertEquals(IngestTaskStatus.BLOCKED, ingestTask.getIngestTaskStatus());
    }

    @Test
    public void testQueryExecuteRetryableError() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "null");
        stream.getStreamStatus().updateOffset("1", "null");

        CoordinatorManagerService cms = mock(CoordinatorManagerService.class);
        ingestTask = new MockIngestTask(stream, streamManager, cms);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, StreamRuntimeError.RETRYABLE_INGEST_ERROR, "Error 600"));
        ingestTask.execute(connection);
        verify(streamManager, times(1))
                .handleStreamError(stream, StreamRuntimeError.RETRYABLE_INGEST_ERROR, "Error 600");
        assertEquals(IngestTaskStatus.BLOCKED, ingestTask.getIngestTaskStatus());
    }

    @Test
    public void testReconcileOffsets_KinesisStream_shouldReturnMiniumOffset() throws IOException {
        stream = MockModels.getInstance().getKinesisStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("shardId-000000000000", "49621794309562052098577634185865805942638218447157198866");
        dataOffsets.put("shardId-000000000001", "49621794309562052098577634185868223794277447705506611218");

        Map<String, String> errorOffsets = new HashMap<>();
        errorOffsets.put("shardId-000000000000", "49621794309562052098577634185867014868457833076331905042");
        errorOffsets.put("shardId-000000000001", "49621794309562052098577634185873059497555906222205435922");

        offsetList.add(dataOffsets);
        offsetList.add(errorOffsets);

        // Execute
        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);

        // Verify
        assertEquals("49621794309562052098577634185865805942638218447157198866", reportedOffsets.get("shardId-000000000000"));
        assertEquals("49621794309562052098577634185868223794277447705506611218", reportedOffsets.get("shardId-000000000001"));
    }

    @Test
    public void testReconcileOffsets_KinesisStreamWithoutErrorOffsets_shouldReturnDataOffset() throws IOException {
        stream = MockModels.getInstance().getKinesisStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(10);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(3);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");

        ingestTask = new DefaultIngestTask(stream, streamManager, coordinatorManagerService,
                recordBatchTunerService);
        List<Map<String, String>> offsetList = new LinkedList<>();
        Map<String, String> dataOffsets = new HashMap<>();
        dataOffsets.put("shardId-000000000000", "49621794309562052098577634185865805942638218447157198866");
        dataOffsets.put("shardId-000000000001", "49621794309562052098577634185868223794277447705506611218");

        offsetList.add(dataOffsets);

        // Execute
        Map<String, String> reportedOffsets = ingestTask.reconcileOffsets(offsetList);

        // Verify
        assertEquals("49621794309562052098577634185865805942638218447157198866", reportedOffsets.get("shardId-000000000000"));
        assertEquals("49621794309562052098577634185868223794277447705506611218", reportedOffsets.get("shardId-000000000001"));
    }

    /**
     * This is unit test to reproduce STREAMING-1052
     * @throws IOException
     */
    @Test
    public void testIngestOnNoData() throws IOException, InvalidConfigException {
        stream = MockModels.getInstance().getStreamWithPlan();
        stream.getStreamStatus().updateReadyForIngestRecordsCount(0);
        stream.getStreamStatus().updateReadyForIngestErrorRecordsCount(0);
        stream.getStreamStatus().updateOffset("0", "0");
        stream.getStreamStatus().updateOffset("1", "0");
        ingestTask = new MockIngestTask(stream, streamManager, coordinatorManagerService);
        Connection connection = mock(Connection.class);
        when(dataIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, null, ""));
        when(errorIngestQM.executeIngestQuery(stream, connection)).thenReturn(new IngestQueryStatus(0, null, ""));
        ingestTask.execute(connection);
        verifyNoInteractions(dataIngestQM);
        verifyNoInteractions(errorIngestQM);
    }
}
