package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;

import java.util.List;

/**
 * An service to provision a stream and devise a provisioning plan for a stream
 * @author sp186129
 *
 */
public interface ProvisionerService {
	/**
	 * Produces a stream allocation plan based on the number of partitions for a stream,
	 * (it takes into account the list of known workers, if not null)
	 * @param stream
	 * @return
	 */
	StreamAllocationPlan provision(Stream stream, List<String> activePartitions, List<String> knownWorkers) throws InvalidConfigException;

	/**
	 * Same as above but without the lisk of known workers
	 * @param stream
	 * @param activePartitions
	 * @return
	 * @throws InvalidConfigException
	 */
	StreamAllocationPlan provision(Stream stream, List<String> activePartitions) throws InvalidConfigException;
}
