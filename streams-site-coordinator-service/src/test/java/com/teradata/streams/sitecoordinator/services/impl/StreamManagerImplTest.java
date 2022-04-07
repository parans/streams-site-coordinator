package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamConfigChangeRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StreamingConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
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

import java.text.MessageFormat;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class StreamManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(StreamManagerImplTest.class);
	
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
	void testStartStream_newStream_shouldRegisterStream() throws IOException, InvalidConfigException {

		// Setup
		SiteManager mockedSiteManager = Mockito.mock(SiteManagerImpl.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", mockedSiteManager);

		DefaultSiteCoordinatorScheduler mockScheduledExecutorService = Mockito.mock(DefaultSiteCoordinatorScheduler.class);
		ReflectionTestUtils.setField(streamManager, "siteCoordinatorScheduler", mockScheduledExecutorService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		doNothing().when(mockedSiteManager).registerStream(any(Stream.class));
		doNothing().when(mockScheduledExecutorService).submitTask(any(Runnable.class));

		// Execute
		streamManager.startStream(startStreamRequestDTO);

		// Verify
		verify(mockedSiteManager, times(1)).registerStream(any());
		verify(mockedSiteManager, times(0)).registerIngestWorkers(any());
		verify(mockScheduledExecutorService, times(1) ).submitTask(any(Runnable.class));

	}

	@Test
	void testStartExistingStream_streamRegistrationFails_shouldNotExecuteStartStreamSequence() throws IOException,
			InvalidConfigException {

		// Setup
		SiteManager mockedSiteManager = Mockito.mock(SiteManagerImpl.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", mockedSiteManager);

		DefaultSiteCoordinatorScheduler mockScheduledExecutorService = Mockito.mock(DefaultSiteCoordinatorScheduler.class);
		ReflectionTestUtils.setField(streamManager, "siteCoordinatorScheduler", mockScheduledExecutorService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		doThrow(DuplicateStreamActionRequestException.class).when(mockedSiteManager).registerStream(any(Stream.class));

		// Execute
		assertThrows(DuplicateStreamActionRequestException.class,
				() -> streamManager.startStream(startStreamRequestDTO));

		// Verify
		verify(mockedSiteManager, times(1)).registerStream(any());
		verify(mockedSiteManager, times(0)).registerIngestWorkers(any());
		verify(mockScheduledExecutorService, times(0)).submitTask(any(Runnable.class));
	}

	@Test
	void testStartStreamSequence() throws IOException, InvalidConfigException, WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ProvisionerService spyProvisionerService = Mockito.spy(ProvisionerService.class);
		WorkerOrchestratorService spyWorkerOrchestratorService = Mockito.spy(WorkerOrchestratorService.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);
		ReflectionTestUtils.setField(streamManager, "provisionerService", spyProvisionerService);
		ReflectionTestUtils.setField(streamManager, "workerOrchestratorService", spyWorkerOrchestratorService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);

		StreamAllocationPlan plan = MockModels.getInstance().getStreamWithPlan().getStreamAllocationPlan();
		when(spyProvisionerService.provision(any(), anyList())).thenReturn(plan);

		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		verify(eventStreamingSystemService, times(1)).getTopicPartitionList(any());
		verify(eventStreamingSystemService, times(1)).updateInitialOffsets(any(), anyList());
		verify(spyProvisionerService, times(1)).provision(any(), anyList());
		verify(spyWorkerOrchestratorService, times(1)).spawnWorkers(any());
		verify(spySiteManager, times(1)).registerIngestWorkers(any());
	}

	@Test
	void testStartStreamSequence_databaseIngestSchedulerThrowsException_shouldInvalidateStreamsAndWorkers() throws IOException,
			InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException{
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ProvisionerService spyProvisionerService = Mockito.spy(ProvisionerService.class);
		WorkerOrchestratorService spyWorkerOrchestratorService = Mockito.spy(WorkerOrchestratorService.class);
		DatabaseIngestScheduler spyDatabaseIngestScheduler = Mockito.spy(DatabaseIngestScheduler.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);
		ReflectionTestUtils.setField(streamManager, "provisionerService", spyProvisionerService);
		ReflectionTestUtils.setField(streamManager, "workerOrchestratorService", spyWorkerOrchestratorService);
		ReflectionTestUtils.setField(streamManager, "dataIngestScheduler", spyDatabaseIngestScheduler);

		doThrow(IngestSchedulerException.class).when(spyDatabaseIngestScheduler).submit(any());

		// execute
		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);

		// verify
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		verify(spySiteManager, times(1)).invalidateStreamAndWorkers(any());
	}

	@Test
	void testStartStreamSequence_throwsStreamIdempotencyException_shouldNotInvalidateStreamsAndWorkers()
			throws IOException,
			InvalidConfigException, WorkerOrchestratorException, StreamIdempotencyException,
			WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ProvisionerService spyProvisionerService = Mockito.spy(ProvisionerService.class);
		WorkerOrchestratorService spyWorkerOrchestratorService = Mockito.spy(WorkerOrchestratorService.class);
		DatabaseIngestScheduler spyDatabaseIngestScheduler = Mockito.spy(DatabaseIngestScheduler.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);
		ReflectionTestUtils.setField(streamManager, "provisionerService", spyProvisionerService);
		ReflectionTestUtils.setField(streamManager, "workerOrchestratorService", spyWorkerOrchestratorService);
		ReflectionTestUtils.setField(streamManager, "dataIngestScheduler", spyDatabaseIngestScheduler);

		doThrow(StreamIdempotencyException.class).when(spyWorkerOrchestratorService).spawnWorkers(any());

		// execute
		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);

		// verify
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		verify(spySiteManager, times(0)).invalidateStreamAndWorkers(any());
	}

	@Test
	void testStopStream() throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		// Cleanup
		streamManager.stopStream(stream.getId());
		assertThrows(Exception.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStopStreamSequence() throws IOException, InvalidConfigException, IngestSchedulerException, InvalidStreamStateException,
			WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException, StreamIdempotencyException {

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		streamManager.stopStreamSequence(stream);
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStopStreamSequence_streamInSTOPPEDState() throws IOException, InvalidConfigException {

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
		SiteManager spySiteManager = Mockito.spy(SiteManager.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", spySiteManager);

		Stream stream = new StreamResource(startStreamRequestDTO);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);
		when(spySiteManager.getStream(any())).thenReturn(stream);

		InvalidConfigException ex = assertThrows(InvalidConfigException.class,
				() -> streamManager.stopStream(stream.getId()));
		assertTrue(ex.getMessage().contains("already in STOPPED state."));
	}

	@Test
	void testStreamRuntimeError_unchecked() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));

		streamManager.handleStreamError(stream, StreamRuntimeError.UNCHECKED_ERROR, "unchecked error");
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
		assertEquals(stream.getStreamStatus().getReason(), MessageFormat.format(
			ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, stream.getId(), ""));
	}

	@Test
	void testStreamRuntimeError_diskFull() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.handleStreamError(stream, StreamRuntimeError.INGEST_DISK_FULL_ERROR, "disk full");
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});

		assertEquals(stream.getStreamStatus().getReason(), MessageFormat.format(
			ErrorMessageTemplates.DISK_FULL_ERROR_MESSAGE, stream.getId()));
	}

	@Test
	void testStreamRuntimeError_consume() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);
        
		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "0", -1, -1, StreamRuntimeError.CONSUME_ERROR, "Consume error");
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test application-test.properties
		Thread.sleep(6_000);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "0", -1, -1, StreamRuntimeError.CONSUME_ERROR, "Consume error");
		// Now the stream should close
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamConsumeErrorCompetingWorkers_consume() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "0", -1, -1, StreamRuntimeError.CONSUME_ERROR, "Consume error");

		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "1", -1, -1, StreamRuntimeError.NO_ERROR, null);

		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test application-test.properties
		Thread.sleep(6_000);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "0", -1, -1, StreamRuntimeError.CONSUME_ERROR, "Consume error");
		// Now the stream should close
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_ingest() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.handleStreamError(stream, StreamRuntimeError.CONSUME_ERROR, "Consume error");
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test application-test.properties
		Thread.sleep(6_000);
		streamManager.handleStreamError(stream, StreamRuntimeError.CONSUME_ERROR, "Consume error");
		// Now the stream should close
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});

		assertEquals(stream.getStreamStatus().getReason(), MessageFormat.format(
			ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, startStreamRequestDTO.getStreamId(), " (CONSUME)"));
	}

	@Test
	void testStreamRuntimeError_connection() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.handleStreamError(stream, StreamRuntimeError.CONNECTION_ERROR, "Connection Error");
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Add another connection error - site-coordinator.stream.connectionFailureThresholdCount=1 in test application-test.properties
		streamManager.handleStreamError(stream, StreamRuntimeError.CONNECTION_ERROR, "Connection Error");
		// Now the stream should close
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});

		assertEquals(stream.getStreamStatus().getReason(), MessageFormat.format(
			ErrorMessageTemplates.UNKNOWN_RUNTIME_ERROR_MESSAGE, startStreamRequestDTO.getStreamId(), " (CONNECTION)"));
	}

	@Test
	void testDestroyIngestWorkerInstance() {
		assertDoesNotThrow(()->{
			streamManager.destroyIngestWorkerInstance("dummyStream","dummySystemId");
		});
	}

	@Test
	void testGetStreams() throws WorkerTimedWaitException, CoordinatorManagerException, InvalidConfigException,
			WorkerOrchestratorException, IngestSchedulerException, IOException, StreamIdempotencyException {

		// Setup
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		// Execute
		List<GetStreamStatusDTO> streamStatusDTOS =  streamManager.getStreams();

		// Verify
		assertEquals(1, streamStatusDTOS.size());
		assertEquals(startStreamRequestDTO.getStreamId(), streamStatusDTOS.get(0).getStreamId());
		assertEquals("STARTED", streamStatusDTOS.get(0).getStatus());
	}

	@Test
	void testGetStreams_statusError() throws WorkerTimedWaitException, CoordinatorManagerException,
			InvalidConfigException,
			WorkerOrchestratorException, IngestSchedulerException, IOException, StreamIdempotencyException {

		// Setup
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		Stream stream = new StreamResource(startStreamRequestDTO);
		siteManager.registerStream(stream);
		streamManager.startStreamSequence(stream);
		assertNotNull(siteManager.getStream(startStreamRequestDTO.getStreamId()));
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), "0", -1, -1, StreamRuntimeError.INGEST_ERROR, "Ingest error");
        
		assertNotNull(stream);

		// Execute
		List<GetStreamStatusDTO> streamStatusDTOS =  streamManager.getStreams();

		// Verify
		assertEquals(0, streamStatusDTOS.size());
	}

	@Test
	void testGetStreams_statusError2() throws IOException {

		// Setup
		SiteManager mockedSiteManager = Mockito.mock(SiteManagerImpl.class);
		ReflectionTestUtils.setField(streamManager, "siteManager", mockedSiteManager);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
		stream.getStreamStatus().setReason("Dummy error");
		Collection<Stream> dummyStreamMap = new ArrayList<>();
		dummyStreamMap.add(stream);

		when(mockedSiteManager.getStreams()).thenReturn(dummyStreamMap);

		assertNotNull(stream);

		// Execute
		List<GetStreamStatusDTO> streamStatusDTOS =  streamManager.getStreams();

		// Verify
		assertEquals(1, streamStatusDTOS.size());
		assertEquals(startStreamRequestDTO.getStreamId(), streamStatusDTOS.get(0).getStreamId());
		assertEquals(StreamStatus.STATE.ERROR.toString(), streamStatusDTOS.get(0).getStatus());
		assertEquals("Dummy error", streamStatusDTOS.get(0).getMessage());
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
	void testConfigureStreams_notblank() throws InvalidConfigException, IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		StreamingConfigDTO config = new StreamingConfigDTO();
		config.setScalerID("unit.test.001");
		config.setConfiguration("none");
		config.setTracker("00000000");

		String streamID = startStreamRequestDTO.getStreamId();
		StreamConfigChangeRequestDTO request = new StreamConfigChangeRequestDTO();
		request.setStreamId(streamID);
		request.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.AUTOSCALE_DISABLED);
		config.addStream(streamID, request);

		{
			// need to register streams
			Stream stream = new StreamResource(startStreamRequestDTO);
			siteManager.registerStream(stream);
		}

		streamID = streamID+"-second";
		startStreamRequestDTO.setStreamId(streamID);

		request = new StreamConfigChangeRequestDTO();
		request.setStreamId(streamID);
		request.setOperation(StreamConfigChangeRequestDTO.ConfigChangeType.AUTOSCALE_ENABLED);
		config.addStream(streamID, request);

		{
			// need to register streams
			Stream stream = new StreamResource(startStreamRequestDTO);
			siteManager.registerStream(stream);
		}

		streamManager.configureStreams(config);
		assertEquals(2, config.getStreams().size());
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

		// change the number of partiotions
		StreamAllocationPlan plan = new StreamAllocationPlan("demostream", 12, 1,
				new DefaultStreamAllocationStrategy(MockModels.getInstance().getPartitions(1)));
		stream.setStreamAllocationPlan(plan);

		streamManager.configureStreams(config);
		assertEquals(1, config.getStreams().size());

		config.getStreams().get(streamId).setTarget(0);
		assertDoesNotThrow(() -> streamManager.configureStreams(config));

		siteManager.invalidateStreamAndWorkers(streamId);
		assertDoesNotThrow(() -> streamManager.configureStreams(config));

		streamManager.stopStreamSequence(stream);
	}

	@Test
	void testOnNewWorker() throws InvalidConfigException, IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		String streamId = startStreamRequestDTO.getStreamId();

		streamManager.onNewWorker(streamId, "fake-system-id");
		assertFalse(false);
	}
}
