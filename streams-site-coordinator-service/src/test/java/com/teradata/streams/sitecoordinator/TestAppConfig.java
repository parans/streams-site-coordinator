package com.teradata.streams.sitecoordinator;

import com.amazonaws.services.ecs.AmazonECS;
import com.teradata.streams.sitecoordinator.exceptions.IngestSchedulerException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.impl.StreamValidationService;
import com.teradata.streams.sitecoordinator.services.scheduler.DatabaseIngestSchedulerImpl;
import com.teradata.streams.sitecoordinator.services.scheduler.IngestTask;
import com.teradata.streams.sitecoordinator.utils.MockModels;

import org.mockito.Mockito;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.annotation.Profile;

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
				.provision(any(Stream.class)))
				.thenReturn(stream.getStreamAllocationPlan());
		return  provisionerService;
	}

	@Bean
	@Primary
	public StreamValidationService mockStreamValidationService() throws InvalidConfigException, IOException {
		StreamValidationService streamValidationService = spy(new StreamValidationService());
		doNothing().when(streamValidationService).validateColumnConfig(any(Stream.class));
		doNothing().when(streamValidationService).validateSourceConfig(any(Stream.class));
		doNothing().when(streamValidationService).validateErrorTableColumnConfig(any(Stream.class));
		return  streamValidationService;
	}
}
