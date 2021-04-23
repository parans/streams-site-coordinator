package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.CoordinatorManagerException;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidStreamStateException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.SiteManager;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.mockito.Mock;
import org.mockito.InjectMocks;

@ActiveProfiles("test")
@RunWith(SpringJUnit4ClassRunner.class)
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class StreamManagerImplTest {
	private final static Logger logger = LoggerFactory.getLogger(StreamManagerImplTest.class);
	
	@Autowired
	StreamManagerImpl streamManager;
	@Autowired
	SiteManager siteManager;

	@Test
	void testStartStream() throws InvalidConfigException, IOException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
	}

	@Test
	void testStartStreamSequence() throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
	}

	@Test
	void testStopStream()throws IOException, InvalidConfigException, IngestSchedulerException, WorkerOrchestratorException, CoordinatorManagerException {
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
	WorkerOrchestratorException, CoordinatorManagerException {

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		streamManager.startStreamSequence(new StreamResource(startStreamRequestDTO));
		Stream stream = siteManager.getStream(startStreamRequestDTO.getStreamId());
		assertNotNull(stream);
		streamManager.stopStreamSequence(stream);
		assertThrows(Exception.class,()->{
			siteManager.getStream(startStreamRequestDTO.getStreamId());
		});
	}
}