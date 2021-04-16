package com.teradata.streams.sitecoordinator.controllers;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DTOValidationTest {
	@Test
	void testValidStartStreamRequest() throws Exception {
		// Rely on Jackson validation for this test
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		assertNotNull(startStreamRequestDTO);
	}
}
