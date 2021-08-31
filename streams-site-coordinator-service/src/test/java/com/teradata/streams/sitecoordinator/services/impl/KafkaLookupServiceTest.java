package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKafkaConfigException;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyCollection;
import static org.mockito.Mockito.anyMap;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;


@ExtendWith(MockitoExtension.class)
class KafkaLookupServiceTest {

	@Spy
	KafkaLookupService kafkaLookupService;

	@Test
	void testGetConnectionProperties_success() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		Properties connectionProperties = kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO);

		assertNotNull(connectionProperties.get("sasl.jaas.config"));

	}

	@Test
	void testConnectionProperties_success_noSASL() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setSaslMechanism(null);

		Properties connectionProperties = kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO);

		assertNull(connectionProperties.get("sasl.jaas.config"));

	}

	@Test
	void testConnectionProperties_validate_SASL_supported_values() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setSaslMechanism("GSSAPI");

		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO);
		});
	}

	@Test
	void testConnectionProperties_validate_SASL_noProtocol() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setSecurityProtocol(null);

		Properties connectionProperties = kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO);
		assertEquals(connectionProperties.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG),"SASL_PLAINTEXT");

	}

	@Test
	void testConnectionProperties_invalid_username() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		kafkaConnectionConfigDTO.setUsername(null);

		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO);
		});
	}


	@Test
	void testGetTopicPartitionCount() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		assertEquals(1,kafkaLookupService.getTopicPartitionCount(startStreamRequestDTO.getKafkaConnectionConfig(),
				"arrivals.topic"));
	}

	@Test
	void testGetTopicPartitionCount_exceptions_Auth() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new AuthenticationException("dummy"));
		assertThrows(Throwable.class,()->{
			kafkaLookupService.getTopicPartitionCount(startStreamRequestDTO.getKafkaConnectionConfig(),
					"arrivals.topic");
		});
	}

	@Test
	void testGetTopicPartitionCount_exceptions_Connection() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new KafkaException("dummy"));
		assertThrows(Throwable.class,()->{
			kafkaLookupService.getTopicPartitionCount(startStreamRequestDTO.getKafkaConnectionConfig(),
					"arrivals.topic");
		});
	}

	@Test
	void testGetTopicPartitionCount_exceptions_InvalidArgs() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new IllegalArgumentException("dummy"));
		assertThrows(Throwable.class,()->{
			kafkaLookupService.getTopicPartitionCount(startStreamRequestDTO.getKafkaConnectionConfig(),
					"arrivals.topic");
		});
	}


	@Test
	void testUpdateOffsets_earliest() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));
		when(consumer.beginningOffsets(anyCollection())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),1000L
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConsumerConfigDTO kafkaConsumerConfig =
				startStreamRequestDTO.getKafkaConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.earliest);

		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());

		// Test update existing offsets
		long startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		long updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(startOffset + 1,updatedStartOffset);
	}

	@Test
	void testUpdateOffsets_latest() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));
		when(consumer.endOffsets(anyCollection())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),9000L
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConsumerConfigDTO kafkaConsumerConfig =
				startStreamRequestDTO.getKafkaConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.latest);
		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());
		// Test update existing offsets
		long startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		long updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(startOffset + 1,updatedStartOffset);
	}

	@Test
	void testUpdateOffsets_latest_auth_error() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));
		when(consumer.endOffsets(anyCollection())).thenThrow(new AuthenticationException("dummuy"));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConsumerConfigDTO kafkaConsumerConfig =
				startStreamRequestDTO.getKafkaConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.latest);
		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		assertThrows(Throwable.class,()->{
			kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
					kafkaConsumerConfig);
		});
	}

	@Test
	void testUpdateOffsets_atTime() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));
		when(consumer.offsetsForTimes(anyMap())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),
				new OffsetAndTimestamp(5000L,1_621_000_000_000L)
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConsumerConfigDTO kafkaConsumerConfig =
				startStreamRequestDTO.getKafkaConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.at_timestamp);
		kafkaConsumerConfig.setEarliestOffsetTimestamp(new Date());

		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());
		// Test update existing offsets
		long startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
				kafkaConsumerConfig);
		long updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(startOffset + 1,updatedStartOffset);

	}

	@Test
	void testUpdateOffsets_atTime_nodate() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConsumerConfigDTO kafkaConsumerConfig =
				startStreamRequestDTO.getKafkaConsumerConfig();
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.at_timestamp);
		kafkaConsumerConfig.setEarliestOffsetTimestamp(null);
		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.updateOffsets(startStreamRequestDTO.getKafkaConnectionConfig(),
					kafkaConsumerConfig);
		}) ;
	}

	@Test
	void testGetTopics_success_shouldReturnTopicList() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenReturn(getDummyTopicMap());

		List<String> topics = kafkaLookupService.getTopics(kafkaConnectionConfigDTO);

		assertEquals(2, topics.size());
	}

	@Test
	void testGetTopics_authenticationException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new AuthenticationException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(kafkaConnectionConfigDTO));
	}

	@Test
	void testGetTopics_authorizationException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new AuthorizationException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(kafkaConnectionConfigDTO));
	}

	@Test
	void testGetTopics_kafkaException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new KafkaException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(kafkaConnectionConfigDTO));
	}

	@Test
	void testGetTopics_IllegalArgumentException_shouldThrowException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new IllegalArgumentException("dummy"));

		assertThrows(Throwable.class, ()-> kafkaLookupService.getTopics(kafkaConnectionConfigDTO));
	}

	private Map<String, List<PartitionInfo>> getDummyTopicMap() {
		String topic1 = "arrivals.topic1";
		List<PartitionInfo> partitionInfoList1 =
				Collections.singletonList(new PartitionInfo(topic1, 0,
						null, null, null));

		String topic2 = "arrivals.topic2";
		List<PartitionInfo> partitionInfoList2 =
				Collections.singletonList(new PartitionInfo(topic2, 0,
						null, null, null));

		Map<String, List<PartitionInfo>> topicPartitionMap = new HashMap<>();
		topicPartitionMap.put(topic1, partitionInfoList1);
		topicPartitionMap.put(topic2, partitionInfoList2);

		return topicPartitionMap;
	}
}
