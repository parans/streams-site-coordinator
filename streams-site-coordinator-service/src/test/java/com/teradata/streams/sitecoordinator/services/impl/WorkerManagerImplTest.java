package com.teradata.streams.sitecoordinator.services.impl;

import com.amazonaws.http.SdkHttpMetadata;
import com.amazonaws.services.ecs.model.StopTaskRequest;
import com.amazonaws.services.ecs.model.StopTaskResult;
import com.teradata.streams.api.common.internal.metrics.MetricEventDto;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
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
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.time.Duration;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@ExtendWith(MockitoExtension.class)
@SpringBootTest(classes = ApplicationLauncher.class,
		properties = { "site-coordinator.stream.orchestrator.platform=dummy" })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class WorkerManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(WorkerManagerImplTest.class);

	@Autowired
	WorkerManagerImpl workerManager;

	@Autowired
	SiteManager siteManager;

	@Mock
	MetricServiceImpl metricService;

	String SITE_ID = UUID.randomUUID().toString();

	@BeforeEach
	void setUp() {
		ReflectionTestUtils.setField(workerManager, "metricService", metricService);
	}

	@Test
	public void testFetchConfig() throws InvalidConfigException, IOException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);

		IngestWorkerAction action = workerManager.fetchConfig(stream.getId(),"worker0");

		assertTrue(action instanceof IngestWorkerConsumeAction);
		logger.info("Worker0 config :{}", action);
	}

	@Test
	public void testFetchInvalidConfig() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);

		IngestWorkerAction action = workerManager.fetchConfig(stream.getId(),"awsworkerid");

		assertTrue(action instanceof IngestWorkerConsumeAction);
		logger.info("Worker0 config :{}", action);
		assertThrows(InvalidConfigException.class, () -> workerManager.fetchConfig(stream.getId(),"awsworkerid"));
	}

	@Test
	public void testBindException() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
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
	public void testCheckWorkerHealth() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		Worker w = workerManager.getUnboundedWorker(stream.getId());

		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.NEW, w.getWorkerStatus().getState());

		w.getTodoQueue();
		workerManager.checkWorkerHealth();
		assertEquals(WorkerStatus.STATE.ONLINE, w.getWorkerStatus().getState());
	}

	@Test
	public void testIngestWorkerStopActionBuilder() {
		IngestWorkerStopAction ingestWorkerStopAction = new IngestWorkerStopAction(SITE_ID,"worker0");
		assertEquals("stop",ingestWorkerStopAction.getAction());
	}

	@Test
	public void testIngestWorkerReportConsumeNoErrorCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(0);

		when(metricService.generateErrorMetricEventDto(any(ConsumeTaskStatusDTO.class), any(String.class)))
				.thenReturn(new MetricEventDto());

		workerManager.reportConsumeStatus("worker0", dto);

		verify(metricService, times(1)).postMetric(any(MetricEventDto.class));
		assertEquals(40, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(0, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}

	@Test
	public void testIngestWorkerReportConsumeWithErrorCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(40);
		dto.setErrorCount(40);

		when(metricService.generateErrorMetricEventDto(any(ConsumeTaskStatusDTO.class), any(String.class)))
				.thenReturn(new MetricEventDto());

		workerManager.reportConsumeStatus("worker0", dto);

		verify(metricService, times(1)).postMetric(any(MetricEventDto.class));
		assertEquals(40, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(40, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}

	@Test
	public void testIngestWorkerReportConsumeNoDataCount() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(40);

		when(metricService.generateErrorMetricEventDto(any(ConsumeTaskStatusDTO.class), any(String.class)))
				.thenReturn(new MetricEventDto());

		workerManager.reportConsumeStatus("worker0", dto);

		verify(metricService, times(1)).postMetric(any(MetricEventDto.class));
		assertEquals(0, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(40, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}

	@Test
	public void testIngestWorkerReportConsumeNoDataNoError() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.CURRENT);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(0);

		when(metricService.generateErrorMetricEventDto(any(ConsumeTaskStatusDTO.class), any(String.class)))
				.thenReturn(new MetricEventDto());

		workerManager.reportConsumeStatus("worker0", dto);

		verify(metricService, times(1)).postMetric(any(MetricEventDto.class));
		assertEquals(0, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(0, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}

	@Test
	public void testIngestWorkerReportConsumeError() throws InvalidConfigException, IOException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		ConsumeTaskStatusDTO dto = new ConsumeTaskStatusDTO();
		dto.setStreamId(stream.getId());
		dto.setConsumeStatus(ConsumeTaskStatusDTO.Status.ERROR);
		dto.setIngestReadyCount(0);
		dto.setErrorCount(0);

		when(metricService.generateErrorMetricEventDto(any(ConsumeTaskStatusDTO.class), any(String.class)))
				.thenReturn(new MetricEventDto());

		workerManager.reportConsumeStatus("worker0", dto);

		verify(metricService, times(1)).postMetric(any(MetricEventDto.class));
		assertEquals(0, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(0, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}

	@Test
	public void testCheckWorkerHealth_destroy_inactive_worker_success() throws IOException, InvalidConfigException {
		// Implement mock for stopTask

		SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
		StopTaskResult stopTaskResult = new StopTaskResult();
		when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_OK);
		stopTaskResult.setSdkHttpMetadata(sdkHttpMetadata);
		when(AwsWorkerOrchestratorServiceTest.amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);


		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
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
	public void testCheckWorkerHealth_destroy_inactive_worker_failure() throws IOException, InvalidConfigException {
		// Implement mock for stopTask

		SdkHttpMetadata sdkHttpMetadata = Mockito.mock(SdkHttpMetadata.class);
		StopTaskResult stopTaskResult = new StopTaskResult();
		when(sdkHttpMetadata.getHttpStatusCode()).thenReturn(HttpStatus.SC_BAD_REQUEST);
		stopTaskResult.setSdkHttpMetadata(sdkHttpMetadata);
		when(AwsWorkerOrchestratorServiceTest.amazonEcs.stopTask(any(StopTaskRequest.class))).thenReturn(stopTaskResult);

		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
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
}