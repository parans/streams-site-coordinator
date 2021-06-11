package com.teradata.streams.sitecoordinator.services.impl;

import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;
import com.teradata.streams.sitecoordinator.models.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;


@Service
public class DefaultProvisionerService implements ProvisionerService {
	
	Logger logger = LoggerFactory.getLogger(DefaultProvisionerService.class);
	
	@Autowired
	KafkaLookupService kafkaLookupService;
	
	public DefaultProvisionerService() {
	}
	
	@Override
	public StreamAllocationPlan provision(Stream stream) throws InvalidConfigException {
		logger.info("provison() - {}", stream.getId());
		ThroughputScheme throughputScheme = stream.getThroughputConfig().getScheme();
		KafkaStreamSourceConfig kafka = (KafkaStreamSourceConfig) stream.getSourceConfig();
		int partitionCount = kafkaLookupService.getTopicPartitionCount(kafka.getConnectionConfig(),
				kafka.getConsumerConfig().getTopicName());
		logger.info("provision() - Total number of partitions: {}", partitionCount);
		
		List<String> workers = new LinkedList<>();
		int workerCount = throughputScheme.numberOfWorkers(partitionCount);
		if(workerCount <= 0) {
			throw new InvalidConfigException("Worker count is 0 for configuration");
		}
		logger.info("provision() - Worker count: {}", workerCount);
		IntStream.range(0, workerCount).forEach(idx -> workers.add("worker" + idx));
		
		StreamAllocationPlan sap =  new StreamAllocationPlan(stream.getId(), partitionCount, workerCount,
				new DefaultStreamAllocationStrategy(partitionCount));
		sap.setWorkerIds(workers);
		return sap;
	}

}
