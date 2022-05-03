package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.DuplicateStreamActionRequestException;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.exceptions.ResourceNotFoundException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.models.StreamStatus;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.scheduler.DefaultIngestTask;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.io.IOException;
import java.util.concurrent.ScheduledExecutorService;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class SiteManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(SiteManagerImplTest.class);

	@Autowired
	WorkerManagerImpl workerManager;

	@Autowired
	SiteManager siteManager;

	@Autowired
	private ScheduledExecutorService scheduledExecutorService;

	@Autowired
	private DatabaseIngestScheduler databaseIngestScheduler;

	@Test
	void testRegisterNewStream() throws IOException, InvalidConfigException {
		StreamResource streamResource = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(streamResource);
		Stream stream = siteManager.getStream(streamResource.getId());
		assertNotNull(stream);
		assertEquals(StreamStatus.STATE.NEW, stream.getStreamStatus().getCurrentState().get() );

		// cleanup
		siteManager.invalidateStreamAndWorkers(stream.getId());
	}

	@Test
	void testRegisterExistingStream_shouldThrowDuplicateStreamActionRequestException() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);

		DuplicateStreamActionRequestException ex = assertThrows(DuplicateStreamActionRequestException.class,
				() -> siteManager.registerStream(stream));

		assertEquals("STARTING", ex.getStreamStatusDTO().getStatus().name());
		assertEquals(stream.getId(), ex.getStreamStatusDTO().getStreamId());
		assertEquals(stream.getManagementPlaneTaskId(), ex.getStreamStatusDTO().getTaskId());
		assertTrue(ex.getMessage().contains("is already registered with SC"));

		// cleanup
		siteManager.invalidateStreamAndWorkers(stream.getId());

	}

	@Test
	void testRegisterNewIngestWorkers_registrationSuccessfulInWorkerManager() throws IOException,
			InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);
		assertNotNull(siteManager.getStream(stream.getId()));

		// cleaup
		siteManager.invalidateStreamAndWorkers(stream.getId());

	}

	@Test
	void testRegisterIngestWorkers_assignWorkersToExistingStream_shouldThrowInvalidConfigException() throws IOException,
			InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);

		assertThrows(InvalidConfigException.class, () -> siteManager.registerIngestWorkers(stream));

		// cleaup
		siteManager.invalidateStreamAndWorkers(stream.getId());

	}

	@Test
	void testInvalidateStreamAndWorkers() throws IOException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);
		assertNotNull( workerManager.fetchConfig(stream,"worker0"));
		siteManager.invalidateStreamAndWorkers(stream.getId());

		assertThrows(ResourceNotFoundException.class,() -> siteManager.getStream(stream.getId()));

	}

	@Test
	void testGetStream() throws IOException, InvalidConfigException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		assertNotNull(siteManager.getStream(stream.getId()));

		// cleanup
		siteManager.invalidateStreamAndWorkers(stream.getId());

	}

	@Test
	void testReconfigureInvalidStream() throws IOException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.STOPPED);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DATA_TRANSFER_ACTIVE);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ERROR);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.DELETED);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.RESET);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
	}

	@Test
	public void testReconfigureStream() throws IOException, IngestSchedulerException, InvalidStreamStateException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class),
				mock(RecordBatchTunerServiceImpl.class));
		databaseIngestScheduler.submit(task);
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);

		siteManager.blockIngestion(stream.getId());
		siteManager.unblockIngestion(stream.getId());

		// execute
		siteManager.reconfigureStream(stream);

		// verify
		assertEquals(stream.getStreamStatus().getCurrentState().get(), StreamStatus.STATE.ACTIVE);
		assertEquals(task.getIngestTaskStatus(), IngestTask.IngestTaskStatus.WAITING);
	}

	@Test
	public void testReconfigureStreamInvalidTaskState() throws IOException, IngestSchedulerException, InvalidStreamStateException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class),
				mock(RecordBatchTunerServiceImpl.class));
		databaseIngestScheduler.submit(task);
		task.setTaskStatus(IngestTask.IngestTaskStatus.TERMINATE);
		doThrow(InvalidStateException.class).when(databaseIngestScheduler).block(any(String.class));
		siteManager.registerStream(stream);
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
	}

	@Test
	public void testReconfigureStreamWorkerException() throws IOException, IngestSchedulerException, InvalidStreamStateException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class),
				 mock(RecordBatchTunerServiceImpl.class));
		databaseIngestScheduler.submit(task);
		siteManager.registerStream(stream);
		siteManager.registerIngestWorkers(stream);
		workerManager.fetchConfig(stream,"worker0");
		workerManager.fetchActions(stream, "worker0");
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
	}
}