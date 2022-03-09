package com.teradata.streams.sitecoordinator.services.impl;

import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.ecs.model.StopTaskRequest;
import software.amazon.awssdk.services.ecs.model.StopTaskResponse;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.dto.worker.TaskRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.IngestWorkerAction;
import com.teradata.streams.sitecoordinator.models.IngestWorkerConsumeAction;
import com.teradata.streams.sitecoordinator.models.IngestWorkerStopAction;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.models.Worker;
import com.teradata.streams.sitecoordinator.models.WorkerStatus;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@ExtendWith(MockitoExtension.class)
@SpringBootTest(classes = ApplicationLauncher.class,
		properties = { "site-coordinator.stream.orchestrator.platform=dummy",
                        "site-coordinator.site.bootstrap.enabled:false" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class WorkerManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(WorkerManagerImplTest.class);

	@Autowired
	WorkerManagerImpl workerManager;

	@Autowired
	SiteManager siteManager;

	String SITE_ID = UUID.randomUUID().toString();

	@BeforeEach
	void setUp() {

	}

	@Test
	void testFetchConfig() throws InvalidConfigException, IOException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		IngestWorkerAction action = workerManager.fetchConfig(stream.getId(),"worker0");

		assertTrue(action instanceof IngestWorkerConsumeAction);
		logger.info("Worker0 config :{}", action);
	}

	@Test
	void testFetchInvalidConfig() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		IngestWorkerAction action = workerManager.fetchConfig(stream.getId(),"awsworkerid");

		assertTrue(action instanceof IngestWorkerConsumeAction);
		logger.info("Worker0 config :{}", action);
		assertThrows(InvalidConfigException.class, () -> workerManager.fetchConfig(stream.getId(),"awsworkerid"));
	}

	@Test
	void testBindException() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		assertThrows(InvalidConfigException.class, () -> workerManager.getUnboundedWorker("random"));
		Worker w1 = workerManager.getUnboundedWorker(stream.getId());

		w1.getWorkerStatus().setState(WorkerStatus.STATE.ONLINE);
		assertThrows(IllegalStateException.class, () -> w1.bind("randomSystemId"));
		w1.getWorkerStatus().setState(WorkerStatus.STATE.OFFLINE);
		Worker w = workerManager.getUnboundedWorker(stream.getId());
		assertNotNull(w);
		w1.bind("randomSystemId");
		assertEquals("randomSystemId", w1.getWorkerSystemId());
		w1.getWorkerStatus().setState(WorkerStatus.STATE.NEW);
		w1.bind("randomSystemId");
		assertEquals("randomSystemId", w1.getWorkerSystemId());
	}

	@Test
	void testCheckWorkerHealth() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		Worker w = workerManager.getUnboundedWorker(stream.getId());

		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.NEW, w.getWorkerStatus().getState());

		w.getTodoQueue();
		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.ONLINE, w.getWorkerStatus().getState());
	}

	@Test
	void testIngestWorkerStopActionBuilder() {
		IngestWorkerStopAction ingestWorkerStopAction = new IngestWorkerStopAction(SITE_ID,"worker0");
		assertEquals("stop",ingestWorkerStopAction.getAction());
	}

	@Test
	void testIngestWorkerReportConsumeNoErrorCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(0);

		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(40, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(0, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeWorkerTotal() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithAlternatePlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(40);

		workerManager.reportConsumeStatus("worker0", dto);
		workerManager.reportConsumeStatus("worker1", dto);

		assertEquals(80, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(80, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeWorkerUpdate() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithAlternatePlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(40);

		workerManager.reportConsumeStatus("worker0", dto);
		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(40, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(40, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeWithErrorCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(40);

		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(40, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(40, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeNoDataCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(40);

		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(0, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(40, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeNoDataNoError() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(0);

		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(0, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(0, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testIngestWorkerReportConsumeError() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.ERROR);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(0);

		workerManager.reportConsumeStatus("worker0", dto);

		assertEquals(0, stream.getStreamStatus().readyForIngestRecordsCount());
		assertEquals(0, stream.getStreamStatus().readyForIngestErrorRecordsCount());
	}

	@Test
	void testReportStatus() throws Exception {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		String streamId = "demostream";
		String workerId = "worker0";

		ConsumeTaskStatusDTO consumeTaskStatus = new ConsumeTaskStatusDTO();
		consumeTaskStatus.setStreamId(stream.getId());
		consumeTaskStatus.setConsumeStatus(ConsumeTaskStatusDTO.Status.ERROR);
		consumeTaskStatus.setIngestReadyCount(0);
		consumeTaskStatus.setErrorCount(0);
		TaskRequestDTO dto = new TaskRequestDTO();
		dto.setIngestWorkerId(workerId);
		dto.setConsumeTaskStatus(consumeTaskStatus);

		assertDoesNotThrow(() -> workerManager.reportStatus(dto));

		siteManager.invalidateStreamAndWorkers(streamId);
	}

	@Test
	void testCheckWorkerHealth_destroy_inactive_worker_success() throws IOException, InvalidConfigException {
		// Implement mock for stopTask

		SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
		StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                .sdkHttpResponse(sdkHttpMetadata).build();
		when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_OK);
		when(AwsWorkerOrchestratorServiceTest.amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);


		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		Worker w = workerManager.getUnboundedWorker(stream.getId());
		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.NEW, w.getWorkerStatus().getState());
		w.getTodoQueue();
		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.ONLINE, w.getWorkerStatus().getState());
		// Change the last updated timestamp of the worker to 5 minutes ago.
		// The testcase will make the worker offline
		w.getWorkerStatus().setUpdatedTime(System.currentTimeMillis()- Duration.ofMinutes(5).toMillis());
		workerManager.checkWorkerHealth();
		verify(AwsWorkerOrchestratorServiceTest.amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
	}

	@Test
	void testCheckWorkerHealth_destroy_inactive_worker_failure() throws IOException, InvalidConfigException {
		// Implement mock for stopTask

		SdkHttpResponse sdkHttpMetadata = Mockito.mock(SdkHttpResponse.class);
		StopTaskResponse stopTaskResult = (StopTaskResponse) StopTaskResponse.builder()
                .sdkHttpResponse(sdkHttpMetadata).build();
		when(sdkHttpMetadata.statusCode()).thenReturn(HttpStatus.SC_BAD_REQUEST);
		when(AwsWorkerOrchestratorServiceTest.amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);

		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		Worker w = workerManager.getUnboundedWorker(stream.getId());
		w.bind("demoAWSTaskId");
		w.getTodoQueue();
		assertEquals(WorkerStatus.STATE.ONLINE, w.getWorkerStatus().getState());
		// Change the last updated timestamp of the worker to 5 minutes ago.
		// The testcase will make the worker offline
		w.getWorkerStatus().setUpdatedTime(System.currentTimeMillis() - Duration.ofMinutes(5).toMillis());
		workerManager.checkWorkerHealth();
		verify(AwsWorkerOrchestratorServiceTest.amazonEcs,atLeast(1)).stopTask(any(StopTaskRequest.class));
	}

	@Test
	void testSubmitActionThrowsInvalidStreamStateExceptionWhenWorkerIsNotFound() throws Exception {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		String streamId = "demostream";
		String workerId = "workerId";
		IngestWorkerAction action = new IngestWorkerStopAction(streamId, workerId);
		assertThrows(InvalidStreamStateException.class, () -> workerManager.submitAction(action));

		siteManager.invalidateStreamAndWorkers(streamId);
	}

	@Test
	void testFetchActionsThrowsInvalidStreamStateExceptionWhenWorkerIsNotFound() throws Exception {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		String streamId = "demostream";
		String workerId = "workerId";
		assertThrows(InvalidStreamStateException.class, () -> workerManager.fetchActions(streamId, workerId));

		siteManager.invalidateStreamAndWorkers(streamId);
	}

	@Test
	void testGetActiveWorkersReturnsRegisteredWorkers() throws Exception {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		String streamId = "demostream";

		List<Worker> workers = workerManager.getActiveWorkers(streamId);
		assertTrue(workers.isEmpty());

		siteManager.invalidateStreamAndWorkers(streamId);
	}

	@Test
	void testGetStreamIfValidThrowsInvalidStreamStateExceptionWhenStreamIsStopped() throws Exception {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);
		String streamId = "demostream";
		String workerId = "workerId";
		IngestWorkerAction action = new IngestWorkerStopAction(streamId, workerId);

		assertThrows(InvalidStreamStateException.class, () -> workerManager.submitAction(action));

		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		siteManager.invalidateStreamAndWorkers(streamId);
	}

	@Test
	void testUnregisterIngestWorkers_registeredWorkersExist_shouldNotThrowException() throws IOException,
			InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		assertDoesNotThrow(() ->workerManager.unregisterIngestWorkers(stream.getId()));
	}

	@Test
	void testUnregisterIngestWorkers_noRegisteredWorkersExist_shouldNotThrowException() throws IOException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);

		assertDoesNotThrow(() -> workerManager.unregisterIngestWorkers(stream.getId()));
	}

	@Test
	void test_overProvisionWorkers() throws IOException, InvalidConfigException {
		assertDoesNotThrow(() -> workerManager.overProvisionWorkers("does not matter", 0));
	}
}
