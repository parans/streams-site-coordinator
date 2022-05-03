package com.teradata.streams.sitecoordinator.services.impl;

import java.text.MessageFormat;
import java.util.LinkedList;
import java.util.List;
import java.util.stream.IntStream;

import com.teradata.streams.sitecoordinator.models.*;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;


@Service
public class DefaultProvisionerService implements ProvisionerService {

	Logger logger = LoggerFactory.getLogger(DefaultProvisionerService.class);

	public DefaultProvisionerService() { }

	@Override
	public StreamAllocationPlan provision(Stream stream, List<String> activePartitions) throws InvalidConfigException {
		return provision(stream, activePartitions, null);
	}
	@Override
	public StreamAllocationPlan provision(Stream stream, List<String> activePartitions, List<String> knownWorkers) throws InvalidConfigException {
		String streamId = stream.getId();
		logger.trace("provision() - streamId: {}", streamId);
		ThroughputScheme throughputScheme = stream.getThroughputConfig().getScheme();

		int partitionCount = activePartitions.size();

		List<String> workers = new LinkedList<>();
		int workerCount = throughputScheme.numberOfWorkers(partitionCount);
		if(workerCount <= 0) {
			logger.error("Worker count is less than or equal to 0 for configuration - streamId: {}, Total num partitions: {}",
				streamId, partitionCount);
			throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, "(START)"));
		}

		logger.info("provision() - streamId: {}, Total num partitions: {}, Worker count: {}", streamId, partitionCount, workerCount);
		IntStream.range(0, workerCount).forEach(idx -> workers.add("worker" + idx));

		StreamAllocationPlan sap =  new StreamAllocationPlan(streamId, partitionCount, workerCount,
				new DefaultStreamAllocationStrategy(activePartitions));
		sap.setWorkerIds(workers);
		return sap;
	}

}
