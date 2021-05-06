package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class KafkaLookupServiceTest {

	@Test
	void testGetConnectionProperties_success() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		KafkaLookupService lookupService = new KafkaLookupService();

		Properties connectionProperties = lookupService.getConnectionProperties(kafkaConnectionConfigDTO);

		assertNotNull(connectionProperties.get("sasl.jaas.config"));

	}

	@Test
	void testConnectionProperties_success_noSASL() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setSaslMechanism(null);

		KafkaLookupService lookupService = new KafkaLookupService();

		Properties connectionProperties = lookupService.getConnectionProperties(kafkaConnectionConfigDTO);

		assertNull(connectionProperties.get("sasl.jaas.config"));

	}
	@Test
	void testConnectionProperties_validate_SASL_supported_values() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setSaslMechanism("GSSAPI");

		KafkaLookupService lookupService = new KafkaLookupService();

		assertThrows(InvalidConfigException.class,()->{
			lookupService.getConnectionProperties(kafkaConnectionConfigDTO);
		});
	}
	@Test
	void testConnectionProperties_invalid_username() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setUsername(null);

		KafkaLookupService lookupService = new KafkaLookupService();

		assertThrows(InvalidConfigException.class,()->{
			lookupService.getConnectionProperties(kafkaConnectionConfigDTO);
		});
	}

	@Test
	void test_GetTopicPartitionCount() throws IOException {
		KafkaLookupService lookupService = new KafkaLookupService();
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		assertThrows(InvalidConfigException.class,()->{
			lookupService.getTopicPartitionCount(kafkaConnectionConfigDTO,"dummytopic");
		});
	}
}