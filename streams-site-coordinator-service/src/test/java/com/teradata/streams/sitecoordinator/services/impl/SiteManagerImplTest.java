package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStateException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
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
import static reactor.core.publisher.Mono.when;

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
	void testRegisterStream() throws IOException, InvalidConfigException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		assertNotNull(siteManager.getStream(stream.getId()));
	}

	@Test
	void testInvalidateStream() throws IOException, InvalidConfigException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		assertNotNull( workerManager.fetchConfig(stream.getId(),"worker0"));
		siteManager.unregisterStream(stream.getId());
		assertThrows(Exception.class,()-> siteManager.getStream(stream.getId()));
	}

	@Test
	void testGetStream() throws IOException, InvalidConfigException, InvalidStreamStateException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		assertNotNull(siteManager.getStream(stream.getId()));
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
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class));
		databaseIngestScheduler.submit(task);
		siteManager.registerStream(stream);
		siteManager.reconfigureStream(stream);
		assertEquals(stream.getStreamStatus().getCurrentState().get(), StreamStatus.STATE.ACTIVE);
		assertEquals(task.getIngestTaskStatus(), IngestTask.IngestTaskStatus.WAITING);
	}

	@Test
	public void testReconfigureStreamInvalidTaskState() throws IOException, IngestSchedulerException, InvalidStreamStateException, InvalidConfigException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		stream.getStreamStatus().getCurrentState().set(StreamStatus.STATE.ACTIVE);
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class));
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
		DefaultIngestTask task = new DefaultIngestTask(stream, mock(StreamManagerImpl.class), mock(CoordinatorManagerServiceImpl.class));
		databaseIngestScheduler.submit(task);
		siteManager.registerStream(stream);
		workerManager.fetchConfig(stream.getId(),"worker0");
		workerManager.fetchActions(stream.getId(), "worker0");
		assertThrows(InvalidStreamStateException.class, () -> siteManager.reconfigureStream(stream));
	}
}