package com.teradata.streams.sitecoordinator.services.impl;

import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.models.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;

/**
 * Default implementation of the Provisioner service.
 * @author sp186129
 *
 */
interface ThroughputScheme {
	int maxPartitonsPerWorker(int partitonCount);
}

class DefaultThroughputScheme implements ThroughputScheme {
	@Override
	public int maxPartitonsPerWorker(int partitionCount) {
		return 3;
	}
}

@Service
public class DefaultProvisionerService implements ProvisionerService {
	
	Logger logger = LoggerFactory.getLogger(DefaultProvisionerService.class);
	
	private ThroughputScheme throughputScheme;
	
	@Autowired
	KafkaLookupService kafkaLookupService;
	
	public DefaultProvisionerService() {
		throughputScheme = new DefaultThroughputScheme();
	}
	
	int numberOfWorkers(int partitionCount) throws InvalidConfigException {
		int partitionsPerWorker = throughputScheme.maxPartitonsPerWorker(partitionCount);
		if(partitionsPerWorker <= 0) {
			throw new InvalidConfigException("Invalid partitions per worker, Number of workers cannot be determined");
		}
		//This equation will provide the ceiling; ceiling is taken when partitionCount
		// is less than partitions per worker
	    return (partitionCount + partitionsPerWorker - 1)/partitionsPerWorker;
	}
	
	@Override
	public StreamAllocationPlan provision(Stream stream) throws InvalidConfigException {
		logger.info("provison() - {}", stream.getId());
		KafkaStreamSourceConfig kafka = (KafkaStreamSourceConfig) stream.getSourceConfig();
		int partitionCount = kafkaLookupService.getTopicPartitionCount(kafka.getConnectionConfig(),
				kafka.getConsumerConfig().getTopicName());
		logger.info("provision() - Total number of partitions: {}", partitionCount);
		
		List<String> workers = new LinkedList<>();
		int workerCount = numberOfWorkers(partitionCount);
		logger.info("provision() - Worker count: {}", workerCount);
		IntStream.range(0, workerCount).forEach(idx -> workers.add("worker" + idx));
		
		StreamAllocationPlan sap =  new StreamAllocationPlan(stream.getId(), partitionCount, workerCount,
				new DefaultStreamAllocationStrategy(partitionCount));
		sap.setWorkerIds(workers);
		return sap;
	}

}
