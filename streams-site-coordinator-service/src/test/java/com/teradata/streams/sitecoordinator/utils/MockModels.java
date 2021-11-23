package com.teradata.streams.sitecoordinator.utils;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.models.DefaultStreamAllocationStrategy;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamResource;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class MockModels {
	private static final MockModels singleton = new MockModels();
	private static final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);


	public static MockModels getInstance() {
		return singleton;
	}

	public StartStreamRequestDTO getValidStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
        if (classLoader == null) {
        	throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-01.json"),StartStreamRequestDTO.class);
	}

	public StartStreamRequestDTO getValidStartStreamKinesisDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
		if (classLoader == null) {
			throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		// TODO: Update partition and offset value in kinesisConsumerConfig (ss-kinesis-dto-01.json ) when The data
		//  types in PartitionOffsetDto are updated to <String, String>
		return mapper.readValue(classLoader
				.getResource("samples/ss-kinesis-dto-01.json"),StartStreamRequestDTO.class);
	}
	
	public StartStreamRequestDTO getValidRawBinaryStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
		if (classLoader == null) {
			throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-04.json"),StartStreamRequestDTO.class);
	}
	
	public StartStreamRequestDTO getValidRawTextStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
		if (classLoader == null) {
			throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-05.json"),StartStreamRequestDTO.class);
	}

	public StartStreamRequestDTO getDecimalTestStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
        if (classLoader == null) {
        	throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-02.json"),StartStreamRequestDTO.class);
	}

	public StartStreamRequestDTO getInvalidDecimalTestStartStreamDTO() throws IOException {
		ClassLoader classLoader = MockModels.class.getClassLoader();
        if (classLoader == null) {
        	throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
		}

		return mapper.readValue(classLoader
				.getResource("samples/ss-dto-03.json"),StartStreamRequestDTO.class);
	}

	public StreamResource getStreamWithAlternatePlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getAlternatePlan(stream.getId()));
		return stream;
	}

	public StreamResource getStreamWithPlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}

	public StreamResource getKinesisStreamWithPlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}
	
	public StreamResource getStreamWithPlanAndNoErrorConfig() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		startStreamRequestDTO.setRecordErrorHandlingConfig(null);
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}

	public List<String> getPartitions(int value){
		List<String> partitionList = new ArrayList<>();
		for(int i=0; i<value; i++){
			partitionList.add(Integer.toString(i));
		}
		return partitionList;
	}

	public List<String> getKinesisPartitions(int value){
		List<String> partitionList = new ArrayList<>();
		for(int i=0; i<value; i++){
			partitionList.add(String.format("shardId-00000000000%s",i));
		}
		return partitionList;
	}

	public StreamAllocationPlan getAlternatePlan(String streamId){
		StreamAllocationPlan sap = new StreamAllocationPlan(
				streamId,
				6,
				2, new DefaultStreamAllocationStrategy(getPartitions(6)));
		sap.setWorkerIds(Arrays.asList("worker0", "worker1"));
		return sap;
	}

	public StreamAllocationPlan getPlan(String streamId){
		StreamAllocationPlan sap = new StreamAllocationPlan(
				streamId,
				1,
				1, new DefaultStreamAllocationStrategy(getPartitions(1)));
		sap.setWorkerIds(Collections.singletonList("worker0"));
		return sap;
	}
	
	public StreamResource getRawBinaryStreamWithPlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidRawBinaryStartStreamDTO();
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}
	
	public StreamResource getRawTextStreamWithPlan() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidRawTextStartStreamDTO();
		StreamResource stream = new StreamResource(startStreamRequestDTO);
		stream.setStreamAllocationPlan(getPlan(stream.getId()));
		return stream;
	}
}