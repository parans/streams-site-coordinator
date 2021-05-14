package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.worker.ConsumeTaskStatusDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.*;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
public class WorkerManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(WorkerManagerImplTest.class);

	@Autowired
	WorkerManagerImpl workerManager;

	@Autowired
	SiteManager siteManager;

	@Test
	public void testFetchConfig() throws InvalidConfigException, IOException {
		StreamResource stream = MockModels.getInstance().getStreamWithPlan();
		siteManager.registerStream(stream);
		assertTrue(workerManager.fetchConfig(stream.getId(),"worker0") instanceof IngestWorkerConsumeAction);
		logger.info("Worker0 config :{}",workerManager.fetchConfig(stream.getId(),"worker0"));
	}

	@Test
	public void testIngestWorkerStopActionBuilder() {
		IngestWorkerStopAction ingestWorkerStopAction = new IngestWorkerStopAction("demostream","worker0");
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
		workerManager.reportConsumeStatus("worker0", dto);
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
		workerManager.reportConsumeStatus("worker0", dto);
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
		workerManager.reportConsumeStatus("worker0", dto);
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
		workerManager.reportConsumeStatus("worker0", dto);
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
		workerManager.reportConsumeStatus("worker0", dto);
		assertEquals(0, stream.getStreamStatus().getReadyForIngestRecordCount().get());
		assertEquals(0, stream.getStreamStatus().getReadyForIngestErrorRecordCount().get());
	}
}