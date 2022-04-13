package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.services.impl.StreamValidationService;
import com.teradata.streams.sitecoordinator.services.scheduler.DatabaseIngestSchedulerImpl;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.mockito.Mockito;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;

import java.io.IOException;
import java.util.concurrent.ScheduledExecutorService;

import static org.mockito.Mockito.*;

@Configuration
@Profile("test")
public class TestAppConfig {

	@Bean
	@Primary
	public DatabaseIngestSchedulerImpl mockDatabaseIngestSchedulerImpl() throws IngestSchedulerException {
		DatabaseIngestSchedulerImpl databaseIngestScheduler = mock(DatabaseIngestSchedulerImpl.class);
		doNothing().when(databaseIngestScheduler).submit(any(IngestTask.class));
		return databaseIngestScheduler;
	}

	@Bean
	@Primary
	public ScheduledExecutorService mockScheduledExecutorService() {
		ScheduledExecutorService scheduledExecutorService = spy(ScheduledExecutorService.class);
		doAnswer(invocation->{
			invocation.getArgument(0,Runnable.class).run();
			return null;
		}).when(scheduledExecutorService).submit(any(Runnable.class));
		return scheduledExecutorService;
	}


	@Bean
	@Primary
	public ProvisionerService mockProvisionerService() throws InvalidConfigException, IOException {
		ProvisionerService provisionerService =
				mock(ProvisionerService.class);
		Stream stream = MockModels.getInstance().getStreamWithPlan();
		when(provisionerService
				.provision(any(Stream.class), anyList()))
				.thenReturn(stream.getStreamAllocationPlan());
		return  provisionerService;
	}

	@Bean
	@Primary
	public StreamValidationService mockStreamValidationService(DBConnectionPool connectionPool,
															   EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory,
															   SystemMetadataService systemMetadataService,
															   Environment env) throws InvalidConfigException{
		StreamValidationService streamValidationService = spy(new StreamValidationService(connectionPool,
				eventStreamingSystemServiceFactory, systemMetadataService, env));
		doNothing().when(streamValidationService).validateAccessToForeignServerTable(any(Stream.class));
		doNothing().when(streamValidationService).validateColumnConfig(any(Stream.class));
		doNothing().when(streamValidationService).validateEventStreamingSystemConfig(any(Stream.class));
		doNothing().when(streamValidationService).validateErrorTableColumnConfig(any(Stream.class));
		return  streamValidationService;
	}
	
	@Bean
	@ConditionalOnProperty(prefix = "site-coordinator.stream.orchestrator", name = "platform", havingValue = "mock")
	public WorkerOrchestratorService mockWorkerOrchestratorService() {
		return Mockito.mock(WorkerOrchestratorService.class);
	}

}
