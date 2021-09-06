package com.teradata.streams.sitecoordinator.services.impl;

import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.models.*;

import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;


@Service
public class DefaultProvisionerService implements ProvisionerService {
	
	Logger logger = LoggerFactory.getLogger(DefaultProvisionerService.class);

	@Autowired
	private BeanFactory beanFactory;
	
	public DefaultProvisionerService() { }
	
	@Override
	public StreamAllocationPlan provision(Stream stream) throws InvalidConfigException {
		String streamId = stream.getId();
		logger.trace("provision() - streamId: {}", streamId);
		ThroughputScheme throughputScheme = stream.getThroughputConfig().getScheme();

		StartStreamRequestDTO.SystemType eventStreamingSystemType = stream.getSourceConfig().getSystemType();
		final String eventStreamingSystemServiceBeanName =
				eventStreamingSystemType.name() + ServiceConstants.SYSTEM_LOOKUP_SERVICE_BEAN_NAME_SUFFIX;
		EventStreamingSystemService eventStreamingSystemService = (EventStreamingSystemService)
				beanFactory.getBean(eventStreamingSystemServiceBeanName);
		int partitionCount = eventStreamingSystemService.getTopicPartitionCount(stream.getSourceConfig());
		
		List<String> workers = new LinkedList<>();
		int workerCount = throughputScheme.numberOfWorkers(partitionCount);
		if(workerCount <= 0) {
			logger.error("Worker count is less then or equal to 0 for configuration - streamId: {}, Total num partitions: {}",
				streamId, partitionCount);
			throw new InvalidConfigException("Worker count is less then or equal to 0 for configuration");
		}

		logger.info("provision() - streamId: {}, Total num partitions: {}, Worker count: {}", streamId, partitionCount, workerCount);
		IntStream.range(0, workerCount).forEach(idx -> workers.add("worker" + idx));
		
		StreamAllocationPlan sap =  new StreamAllocationPlan(streamId, partitionCount, workerCount,
				new DefaultStreamAllocationStrategy(partitionCount));
		sap.setWorkerIds(workers);
		return sap;
	}

}
