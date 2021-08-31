package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

class DTOValidationTest {
	@Test
	void testValidKafkaStartStreamRequest() throws Exception {
		// Rely on Jackson validation for this test
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		assertNotNull(startStreamRequestDTO);
	}

	@Test
	void testValidStartKinesisStreamRequest() throws Exception {
		// Rely on Jackson validation for this test
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
		assertNull(startStreamRequestDTO.getKafkaConnectionConfig());
		assertNull(startStreamRequestDTO.getKafkaConsumerConfig());

		assertNotNull(startStreamRequestDTO.getKinesisConsumerConfig());
		assertNotNull(startStreamRequestDTO.getKinesisConnectionConfig());

		assertNotNull(startStreamRequestDTO);
	}
}
