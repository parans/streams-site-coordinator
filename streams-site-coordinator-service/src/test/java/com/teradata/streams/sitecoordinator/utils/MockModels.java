package com.teradata.streams.sitecoordinator.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.StreamResource;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

public class MockModels {
	private static final MockModels singleton = new MockModels();
	private static final ObjectMapper mapper = new ObjectMapper();

	public static MockModels getInstance() {
		return singleton;
	}

	public StartStreamRequestDTO getValidStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-01.json"),StartStreamRequestDTO.class);
	}

	public StreamResource getStreamWithPlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		StreamResource stream = StreamResource.from(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}
	public StreamAllocationPlan getPlan(String streamId){
		return new StreamAllocationPlan(
				streamId,
				1,
				Collections.singletonList("worker0"),
				workerId -> Collections.singletonList("0"));
	}
}