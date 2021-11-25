package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.GetStreamStatusDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.services.SiteManager;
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
import java.util.List;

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
	void testStartStream() throws InvalidConfigException, IOException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException, StreamIdempotencyException {
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));

		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());

		assertNotNull(stream);
	}

	@Test
	void testStartStreamSequence() throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());

		assertNotNull(stream);
		verify(eventStreamingSystemService, times(1)).getTopicPartitionList(any());
		verify(eventStreamingSystemService, times(1)).updateInitialOffsets(any(), anyList());

	}

	@Test
	void testStopStream() throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.stopStreamSequence(stream);
		assertThrows(ResourceNotFoundException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_unchecked() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, WorkerTimedWaitException, StreamIdempotencyException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.handleStreamError(stream, StreamRuntimeError.UNCHECKED_ERROR);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.handleStreamError(stream, StreamRuntimeError.INGEST_DISK_FULL_ERROR);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), -1, -1, StreamRuntimeError.CONSUME_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test application-test.properties
		Thread.sleep(6_000);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), -1, -1, StreamRuntimeError.CONSUME_ERROR);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.handleStreamError(stream, StreamRuntimeError.CONSUME_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test application-test.properties
		Thread.sleep(6_000);
		streamManager.handleStreamError(stream, StreamRuntimeError.CONSUME_ERROR);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.handleStreamError(stream, StreamRuntimeError.CONNECTION_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Add another connection error - site-coordinator.stream.connectionFailureThresholdCount=1 in test application-test.properties
		streamManager.handleStreamError(stream, StreamRuntimeError.CONNECTION_ERROR);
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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);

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

		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), -1, -1, StreamRuntimeError.INGEST_ERROR);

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
}
