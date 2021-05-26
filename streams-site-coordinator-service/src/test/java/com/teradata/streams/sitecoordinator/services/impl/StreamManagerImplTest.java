package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.*;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@TestPropertySource(locations="classpath:test.properties")
class StreamManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(StreamManagerImplTest.class);
	
	@Autowired
	StreamManagerImpl streamManager;
	@Autowired
	SiteManager siteManager;

	@Test
	void testStartStream() throws InvalidConfigException, IOException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
	}

	@Test
	void testStartStreamSequence() throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
	}

	@Test
	void testStopStream()throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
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
	WorkerOrchestratorException, CoordinatorManagerException, WorkerTimedWaitException {

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.stopStreamSequence(stream);
		assertThrows(InvalidConfigException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_unchecked() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.updateIngestStatus(startStreamRequestDTO.getStreamId(), -1, 0, StreamRuntimeError.UNCHECKED_ERROR);
		assertThrows(InvalidConfigException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_consume() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), -1, -1, StreamRuntimeError.CONSUME_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test test.properties
		Thread.sleep(6_000);
		streamManager.updateConsumeStatus(startStreamRequestDTO.getStreamId(), -1, -1, StreamRuntimeError.CONSUME_ERROR);
		// Now the stream should close
		assertThrows(InvalidConfigException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_ingest() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.updateIngestStatus(startStreamRequestDTO.getStreamId(), -1, 0, StreamRuntimeError.CONSUME_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Wait 6 seconds - site-coordinator.stream.failedStateWaitThresholdSeconds=5 in test test.properties
		Thread.sleep(6_000);
		streamManager.updateIngestStatus(startStreamRequestDTO.getStreamId(), -1, 0
                , StreamRuntimeError.CONSUME_ERROR);
		// Now the stream should close
		assertThrows(InvalidConfigException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	void testStreamRuntimeError_connection() throws InvalidConfigException, CoordinatorManagerException, WorkerOrchestratorException, IngestSchedulerException, IOException, InterruptedException, WorkerTimedWaitException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.updateIngestStatus(startStreamRequestDTO.getStreamId(), -1, 0
                , StreamRuntimeError.CONNECTION_ERROR);
		// Stream should still be active
		stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		// Add another connection error - site-coordinator.stream.connectionFailureThresholdCount=1 in test test.properties
		streamManager.updateIngestStatus(startStreamRequestDTO.getStreamId(), -1, 0,
                 StreamRuntimeError.CONNECTION_ERROR);
		// Now the stream should close
		assertThrows(InvalidConfigException.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}

	@Test
	public void testDestroyIngestWorkerInstance() {
		assertDoesNotThrow(()->{
			streamManager.destroyIngestWorkerInstance("dummyStream","dummySystemId");
		});
	}
}