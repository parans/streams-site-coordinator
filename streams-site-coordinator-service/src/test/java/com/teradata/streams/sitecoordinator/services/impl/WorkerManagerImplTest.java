package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.*;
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
import org.springframework.test.context.junit4.SpringJUnit4ClassRunner;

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
	public void testIngestWorkerStopActionBuilder(){
		IngestWorkerStopAction ingestWorkerStopAction = new IngestWorkerStopAction("demostream","worker0");
		assertEquals("stop",ingestWorkerStopAction.getAction());
	}

}