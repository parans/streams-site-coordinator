package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class StreamResourceTest {

	@Test
	void testConstructor_ErrorConfig() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		StreamResource streamResource = new StreamResource(startStreamRequestDTO);
		assertNotNull(streamResource.getRecordErrorHandlingConfig());

	}

	@Test
	void testConstructor_ErrorConfig_recordhandling_null() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		startStreamRequestDTO.setRecordErrorHandlingConfig(null);
		StreamResource streamResource = new StreamResource(startStreamRequestDTO);
		assertNull(streamResource.getRecordErrorHandlingConfig());
	}

	@Test
	void testConstructor_ErrorConfig_errortable_null() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		startStreamRequestDTO.getRecordErrorHandlingConfig().setErrorTableName(null);
		StreamResource streamResource = new StreamResource(startStreamRequestDTO);
		assertNull(streamResource.getRecordErrorHandlingConfig());
	}
}