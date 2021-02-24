package com.teradata.streams.sitecoordinator.services.impl;

import java.util.LinkedList;
import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import org.springframework.stereotype.Service;

import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamModel;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;

/**
 * 
 * @author sp186129
 *
 */
@Service
public class DefaultProvisionerService implements ProvisionerService {

	@Override
	public StreamAllocationPlan provision(StreamModel streamModel) {
		//This is a dummy implementation
		List<String> workers = new LinkedList<>();
		IntStream.range(0, 5).forEach( idx -> {
			workers.add("worker" + idx);
		});
		StreamAllocationPlan sap = new StreamAllocationPlan(UUID.randomUUID().toString(), 
				15, workers, new DefaultStreamAllocationStrategy(15, workers));
		return sap;
	}

}
