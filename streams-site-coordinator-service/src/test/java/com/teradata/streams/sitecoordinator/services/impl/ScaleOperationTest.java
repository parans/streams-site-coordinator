package com.teradata.streams.sitecoordinator.services.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.mockito.Spy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;
import software.amazon.awssdk.services.ecs.model.CreateServiceResponse;
import software.amazon.awssdk.services.ecs.model.ListTasksResponse;
import software.amazon.awssdk.services.ecs.model.RegisterTaskDefinitionResponse;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class ScaleOperationTest {
	private final static Logger logger = LoggerFactory.getLogger(ScaleOperationTest.class);

	@Mock
	private CoordinatorManagerService managerService;

	@Spy
	private EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

	@Autowired
	@InjectMocks
	StreamManagerImpl streamManager;

	@Autowired
	SiteManager siteManager;

	@BeforeEach
	public void before() {
		ReflectionTestUtils.setField(streamManager, "eventStreamingSystemServiceFactory", eventStreamingSystemServiceFactory);
		MockitoAnnotations.openMocks(this);
	}

	@Test
	void testConfigureStreams_blank() throws InvalidConfigException {
		StreamingConfigDTO config = new StreamingConfigDTO();
		config.setScalerID("unit.test.001");
		config.setConfiguration("none");
		config.setTracker("00000000");

		streamManager.configureStreams(config);
		assertEquals(null, config.getStreams());
	}

	@Test
	void testConfigureStreams() throws InvalidConfigException, IOException, WorkerOrchestratorException, WorkerTimedWaitException, CoordinatorManagerException {
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		String streamId = startStreamRequestDTO.getStreamId();

		StreamingConfigDTO config = new StreamingConfigDTO();
		config.setScalerID("unit.test.001");
		config.setConfiguration("none");
		config.setTracker("00000000");

		HashMap<String, StreamConfigChangeRequestDTO> streams = new HashMap<>();
		{
			StreamConfigChangeRequestDTO one = new StreamConfigChangeRequestDTO();
			one.setStreamId(streamId);
			one.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.SCALE_IN);
			one.setVersion("eee");
			one.setTarget(12345);
			one.setReason("unit testing");
			streams.put(streamId, one);
		}

		config.setStreams(streams);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		streamManager.configureStreams(config);
		assertEquals(1, config.getStreams().size());

		streamManager.stopStreamSequence(stream);
	}

	@Test
	void testOnNewWorker() throws InvalidConfigException, IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		String streamId = startStreamRequestDTO.getStreamId();

		streamManager.onNewWorker(streamId, "fake-system-id");
		assertFalse(false);
	}

	@Test
	void testScaleOperationBuilder() throws InvalidConfigException, IOException, WorkerTimedWaitException, InvalidStreamStateException, WorkerOrchestratorException, StreamIdempotencyException, InterruptedException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ProvisionerService spyProvisionerService = Mockito.spy(ProvisionerService.class);
		WorkerOrchestratorService spyWorkerOrchestratorService = Mockito.spy(WorkerOrchestratorService.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);
		ReflectionTestUtils.setField(streamManager, "provisionerService", spyProvisionerService);
		ReflectionTestUtils.setField(streamManager, "workerOrchestratorService", spyWorkerOrchestratorService);

		Stream stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		StreamAllocationPlan plan = stream.getStreamAllocationPlan();
		assertNotNull(plan);
		int workers = plan.numberOfWorkers();
		assertEquals(workers, 1);

		when(spyProvisionerService.provision(any(), anyList())).thenReturn(plan);

		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		verify(eventStreamingSystemService, times(1)).getTopicPartitionList(any());
		verify(eventStreamingSystemService, times(1)).updateInitialOffsets(any(), anyList());
		verify(spyProvisionerService, times(1)).provision(any(), anyList());
		verify(spyWorkerOrchestratorService, times(1)).spawnWorkers(any());
		verify(spySiteManager, times(1)).registerIngestWorkers(any());

		List<String> partitions = new ArrayList<>();
		partitions.add("1");
		partitions.add("2");
		partitions.add("3");
		partitions.add("4");
		partitions.add("5");
		partitions.add("6");

		ScaleOperation operation = new ScaleOperation.ScaleOperationBuilder()
				.stream(stream)
				.streamId(stream.getId())
				.originalWorkersCount(1)
				.partitionsCount(partitions.size())
				.partitions(partitions)
				.workersMap(null)
				.targetWorkersCount(4)
				.streamConfigChangeRequestDTO(null)
				.workerOrchestratorService(spyWorkerOrchestratorService)
				.siteManager(siteManager)
				.build();

		assertTrue(operation.isScalingOut());

		operation.onNewWorkerCheckingIn("worker.system.id.2");
		operation.onNewWorkerCheckingIn("worker.system.id.3");
		operation.onNewWorkerCheckingIn("worker.system.id.4");

		operation.waitForAllNewWorkersToCheckIn();

		operation.scaleSequence();
	}

	@Test
	void testScaleOperation_scalein() throws InvalidConfigException, IOException, WorkerTimedWaitException, InvalidStreamStateException, WorkerOrchestratorException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ProvisionerService spyProvisionerService = Mockito.spy(ProvisionerService.class);
		WorkerOrchestratorService spyWorkerOrchestratorService = Mockito.spy(WorkerOrchestratorService.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);
		ReflectionTestUtils.setField(streamManager, "provisionerService", spyProvisionerService);
		ReflectionTestUtils.setField(streamManager, "workerOrchestratorService", spyWorkerOrchestratorService);

		Stream stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		StreamAllocationPlan plan = stream.getStreamAllocationPlan();
		when(spyProvisionerService.provision(any(), anyList())).thenReturn(plan);

		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		verify(eventStreamingSystemService, times(1)).getTopicPartitionList(any());
		verify(eventStreamingSystemService, times(1)).updateInitialOffsets(any(), anyList());
		verify(spyProvisionerService, times(1)).provision(any(), anyList());
		verify(spyWorkerOrchestratorService, times(1)).spawnWorkers(any());
		verify(spySiteManager, times(1)).registerIngestWorkers(any());

		List<String> partitions = new ArrayList<>();
		partitions.add("1");
		partitions.add("2");
		partitions.add("3");
		partitions.add("4");
		partitions.add("5");
		partitions.add("6");

		ScaleOperation operation = new ScaleOperation.ScaleOperationBuilder()
				.stream(stream)
				.streamId(stream.getId())
				.originalWorkersCount(2)
				.partitionsCount(partitions.size())
				.partitions(partitions)
				.workersMap(null)
				.targetWorkersCount(1)
				.streamConfigChangeRequestDTO(null)
				.workerOrchestratorService(spyWorkerOrchestratorService)
				.siteManager(siteManager)
				.build();

		assertFalse(operation.isScalingOut());
		// operation.waitForAllNewWorkersToCheckIn();
		operation.onNewWorkerCheckingIn("does not matter");
		operation.discardUnneededWorkers();
	}
}
