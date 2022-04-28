package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO.KafkaSecurityProtocol;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKafkaConfigException;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyCollection;
import static org.mockito.Mockito.anyMap;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


@ExtendWith(MockitoExtension.class)
class KafkaLookupServiceTest {

	KafkaLookupService kafkaLookupService;

	@Mock
	Function<Properties, Consumer<String, String>> consumer;

	public KafkaLookupServiceTest() {
		kafkaLookupService = Mockito.spy(new KafkaLookupService(consumer));
	}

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
		kafkaConnectionConfigDTO.setSecurityProtocol(KafkaConnectionConfigDTO.KafkaSecurityProtocol.PLAINTEXT);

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

		assertThrows(InvalidConfigException.class,
				() -> kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO));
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
	void testConnectionProperties_plaintext_security() throws IOException, InvalidConfigException {
		KafkaConnectionConfigDTO configDto = new KafkaConnectionConfigDTO();
		configDto.setSecurityProtocol(KafkaConnectionConfigDTO.KafkaSecurityProtocol.PLAINTEXT);
		configDto.setBootstrapServers("localhost:9223");
		configDto.setExtraConnectionProperties(Collections.emptyMap());

		Properties properties = kafkaLookupService.getConnectionProperties(configDto);

		assertNull(properties.get(SaslConfigs.SASL_JAAS_CONFIG));
		assertEquals("PLAINTEXT", properties.get(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG));
	}
	
	@Test
	void testConnectionProperties_unsupported_security_protocols_throw_error() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		KafkaConnectionConfigDTO kafkaConnectionConfigDTO = startStreamRequestDTO.getKafkaConnectionConfig();
		
		kafkaConnectionConfigDTO.setSecurityProtocol(KafkaSecurityProtocol.SASL_PLAINTEXT);
		assertThrows(InvalidConfigException.class, 
				()-> kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO));
	
		kafkaConnectionConfigDTO.setSecurityProtocol(KafkaSecurityProtocol.SSL);
		assertThrows(InvalidConfigException.class, 
				() -> kafkaLookupService.getConnectionProperties(kafkaConnectionConfigDTO));
	}

	@Test
	void testValidateConfig_success() throws IOException, InvalidConfigException {
		// setup
		doReturn(MockModels.getInstance().getPartitions(1)).when(kafkaLookupService).getTopicPartitionList(any());

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		// verify
		assertDoesNotThrow(() -> {
			kafkaLookupService.validateConfig(stream);
		});

		verify(kafkaLookupService, times(1)).getTopicPartitionList(any());
	}

	@Test
	void testValidateConfig_getPartitionCountThrowsException_throwsInvalidConfigException() throws IOException,
			InvalidConfigException {
		// setup
		doThrow(InvalidConfigException.class).when(kafkaLookupService).getTopicPartitionList(any());

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		// verify
		assertThrows(InvalidConfigException.class, () -> {
			kafkaLookupService.validateConfig(stream);
		});

		verify(kafkaLookupService, times(1)).getTopicPartitionList(any());
	}

	@Test
	void testGetTopicPartitionCount() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.singletonList(
				new PartitionInfo("arrivals.topic",0,null,null,null)));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		assertEquals(1,kafkaLookupService.getTopicPartitionList(stream.getSourceConfig()).size());
	}

	@Test
	void testGetTopicPartitionCount_noPartition_shouldThrowInvalidConfigException() throws IOException,
			InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenReturn(Collections.emptyList());

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.getTopicPartitionList(stream.getSourceConfig());
		});
	}

	@Test
	void testGetTopicPartitionCount_exceptions_Auth() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new AuthenticationException("dummy"));
		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.getTopicPartitionList(stream.getSourceConfig());
		});
	}

	@Test
	void testGetTopicPartitionCount_exceptions_Connection() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new KafkaException("dummy"));
		assertThrows(InvalidConfigException.class, ()->{
			kafkaLookupService.getTopicPartitionList(stream.getSourceConfig());
		});
	}

	@Test
	void testGetTopicPartitionCount_exceptions_InvalidArgs() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.partitionsFor(anyString())).thenThrow(new IllegalArgumentException("dummy"));
		assertThrows(IllegalArgumentException.class,()->{
			kafkaLookupService.getTopicPartitionList(stream.getSourceConfig());
		});
	}

	@Test
	void testUpdateOffsets_earliest() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));

		List<String> activePartitions = new ArrayList<>();
		activePartitions.add("0");
		when(consumer.beginningOffsets(anyCollection())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),1000L
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());

		KafkaConsumerConfigDTO kafkaConsumerConfig = kafkaStreamSourceConfig.getConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.earliest);

		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());

		// Test update existing offsets
		String startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		String expectedOffset = String.valueOf(Long.parseLong(startOffset) + 1);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		String updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(expectedOffset,updatedStartOffset);

		assertEquals(1, stream.getStreamStatus().getLastCommitedOffsets().size());

	}

	@Test
	void testUpdateOffsets_latest() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));

		List<String> activePartitions = new ArrayList<>();
		activePartitions.add("0");
		when(consumer.endOffsets(anyCollection())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),9000L
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());

		KafkaConsumerConfigDTO kafkaConsumerConfig = kafkaStreamSourceConfig.getConsumerConfig();
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.latest);

		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());

		// Test update existing offsets
		String startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		String expectedOffset = String.valueOf(Long.parseLong(startOffset) + 1);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		String updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(expectedOffset,updatedStartOffset);

		assertEquals(1, stream.getStreamStatus().getLastCommitedOffsets().size());

	}

	@Test
	void testUpdateOffsets_latest_auth_error() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));

		List<String> activePartitions = new ArrayList<>();
		activePartitions.add("0");
		when(consumer.endOffsets(anyCollection())).thenThrow(new AuthenticationException("dummuy"));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());

		KafkaConsumerConfigDTO kafkaConsumerConfig = kafkaStreamSourceConfig.getConsumerConfig();

		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.latest);
		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		});
		assertEquals(0, stream.getStreamStatus().getLastCommitedOffsets().size());

	}

	@Test
	void testUpdateOffsets_atTime() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		List<String> activePartitions = new ArrayList<>();
		activePartitions.add("0");
		when(consumer.offsetsForTimes(anyMap())).thenReturn(Collections.singletonMap(
				new TopicPartition("arrivals.topic",0),
				new OffsetAndTimestamp(5000L,1_621_000_000_000L)
		));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());

		KafkaConsumerConfigDTO kafkaConsumerConfig = kafkaStreamSourceConfig.getConsumerConfig();

		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.at_timestamp);
		kafkaConsumerConfig.setEarliestOffsetTimestamp(new Date());

		// Test update missing offsets
		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		assertNotNull(kafkaConsumerConfig.getPartitionOffsets());

		// Test update existing offsets
		String startOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		String expectedOffset = String.valueOf(Long.parseLong(startOffset) + 1);
		kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		String updatedStartOffset = kafkaConsumerConfig.getPartitionOffsets().get(0).getStartOffset();
		assertEquals(expectedOffset,updatedStartOffset);

		assertEquals(1, stream.getStreamStatus().getLastCommitedOffsets().size());

	}

	@Test
	void testUpdateOffsets_atTime_nodate() throws IOException {
		// setup
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		List<String> activePartitions = new ArrayList<>();
		activePartitions.add("0");

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());

		KafkaConsumerConfigDTO kafkaConsumerConfig = kafkaStreamSourceConfig.getConsumerConfig();

		kafkaConsumerConfig.setPartitionOffsets(null);
		kafkaConsumerConfig.setDefaultStartOffset(KafkaConsumerConfigDTO.DefaultStartOffset.at_timestamp);
		kafkaConsumerConfig.setEarliestOffsetTimestamp(null);

		// verify
		assertThrows(InvalidConfigException.class,()->{
			kafkaLookupService.updateInitialOffsets(stream, activePartitions);
		}) ;

		assertEquals(0, stream.getStreamStatus().getLastCommitedOffsets().size());

	}

	@Test
	void testGetTopics_success_shouldReturnTopicList() throws IOException, InvalidConfigException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenReturn(getDummyTopicMap());

		List<String> topics = kafkaLookupService.getTopics(stream.getSourceConfig());

		assertEquals(2, topics.size());
	}

	@Test
	void testGetTopics_authenticationException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new AuthenticationException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(stream.getSourceConfig()));
	}

	@Test
	void testGetTopics_authorizationException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new AuthorizationException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(stream.getSourceConfig()));
	}

	@Test
	void testGetTopics_kafkaException_shouldThrowInvalidKafkaConfigException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new KafkaException("dummy"));

		assertThrows(InvalidKafkaConfigException.class, ()-> kafkaLookupService.getTopics(stream.getSourceConfig()));
	}

	@Test
	void testGetTopics_IllegalArgumentException_shouldThrowException() throws IOException {
		KafkaConsumer<String,String> consumer = Mockito.mock(KafkaConsumer.class);
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		doReturn(consumer).when(kafkaLookupService).getKafkaConsumer(any(Properties.class));
		when(consumer.listTopics()).thenThrow(new IllegalArgumentException("dummy"));

		assertThrows(Throwable.class, ()-> kafkaLookupService.getTopics(stream.getSourceConfig()));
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
