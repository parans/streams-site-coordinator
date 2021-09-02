package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKafkaConfigException;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;


@Service("KAFKA" + ServiceConstants.SYSTEM_LOOKUP_SERVICE_BEAN_NAME_SUFFIX)
public class KafkaLookupService implements EventStreamingSystemService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaLookupService.class);
    // TODO Evaluate if passing password this is a security vulnerability
    private static final String AUTH_SECRET_KEY = "password";
    private static final String JAAS_SASL_TEMPLATE
            = "org.apache.kafka.common.security.plain.PlainLoginModule required" +
            " username=\"%s\" %s=\"%s\";";


	Properties getConnectionProperties(KafkaConnectionConfigDTO kafkaConnectionConfigDTO)
			throws InvalidConfigException {
		Properties kafkaConnectionProperties = new Properties();
		kafkaConnectionProperties.putAll(kafkaConnectionConfigDTO.getExtraConnectionProperties());
		kafkaConnectionProperties.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG,
				kafkaConnectionConfigDTO.getBootstrapServers());
		if (kafkaConnectionConfigDTO.getSaslMechanism() != null) {
			if (!"PLAIN".equals(kafkaConnectionConfigDTO.getSaslMechanism())) {
				throw new InvalidConfigException("KafkaConnectionConfig->saslMechanism value invalid. Only SASL " +
						"mechanism" +
						" value PLAIN is supported");
			}
			kafkaConnectionProperties.put(SaslConfigs.SASL_MECHANISM, kafkaConnectionConfigDTO.getSaslMechanism());
			String securityProtocol = kafkaConnectionConfigDTO.getSecurityProtocol() == null ?
					"SASL_PLAINTEXT" : String.valueOf(kafkaConnectionConfigDTO.getSecurityProtocol());
			kafkaConnectionProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG,
					securityProtocol);
			if (null == kafkaConnectionConfigDTO.getUsername() ||
					null == kafkaConnectionConfigDTO.getPassword()) {
				throw new InvalidConfigException("KafkaConnectionConfig->username/password value is invalid");

			}
			String jaasCfg = String.format(JAAS_SASL_TEMPLATE,
					kafkaConnectionConfigDTO.getUsername(),
					AUTH_SECRET_KEY,
					kafkaConnectionConfigDTO.getPassword());
			kafkaConnectionProperties.put(SaslConfigs.SASL_JAAS_CONFIG, jaasCfg);
		}
		// Deserializers needed to initialize Kafka Consumer
		kafkaConnectionProperties
				.setProperty("key.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");
		kafkaConnectionProperties
				.setProperty("value.deserializer", "org.apache.kafka.common.serialization.ByteArrayDeserializer");

		return kafkaConnectionProperties;
	}

	/**
	 * Returns a Kafka Consumer given connection properties
	 *
	 * @param kafkaConnectionProperties kafka connection properties
	 * @return Kafka Consumer
	 */
	KafkaConsumer<String, String> getKafkaConsumer(Properties kafkaConnectionProperties) {
		return new KafkaConsumer<>(kafkaConnectionProperties);
	}

    @Override
    public void validateConfig(Stream stream) throws InvalidConfigException {
        // TODO: Remove this once update offset code is moved outside validation code
        KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) stream.getSourceConfig();
        KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();
        String topic = kafkaConsumerConfigDTO.getTopicName();

        // Validate that topic exits
        int partitionCount = getTopicPartitionCount(stream.getSourceConfig());
        logger.info("Validated Kafka Config - topic: {}, partitionCount: {}", topic, partitionCount);

        // TODO: move update offset logic outside of validation code
        // Update consume partition offsets
        updateOffsets(stream.getSourceConfig());
        //update the offsets in the StreamStatus for this stream
        kafkaConsumerConfigDTO
                .getPartitionOffsets()
                .stream()
                .forEach(offsetDto -> {
                    stream.getStreamStatus().updateOffset(Integer.toString(offsetDto.getPartition()),
                            Long.toString(offsetDto.getStartOffset()));
                });
    }

	@Override
	public int getTopicPartitionCount(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
		logger.info("getTopicPartitionCount() begin");
		KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) streamSourceConfig;
		KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();
		KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();
		String topicName = kafkaConsumerConfigDTO.getTopicName();

		Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);

		try (KafkaConsumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
			List<PartitionInfo> partitions = consumer.partitionsFor(topicName);
			logger.info("getTopicPartitionCount() found partitions -topicName: {}, partitions: {}", topicName,
					partitions);
			if (partitions == null) {

				throw new InvalidConfigException("Topic lookup failed due to null partitions");
			}

			return partitions.size();

		} catch (AuthenticationException | AuthorizationException e) {
			logger.error("Kafka error " + e);
			logger.info("getTopicPartitionCount()  - Topic lookup failed, topicName: {} ", topicName);

			throw new InvalidConfigException("Topic lookup failed due to security error", e);

		} catch (KafkaException e) {
			logger.error("Kafka error " + e);
			logger.info("getTopicPartitionCount()  - Topic lookup failed, topicName: {} ", topicName );

			throw new InvalidConfigException("Topic lookup failed due to Kafka error", e);
		}
	}

	@Override
	public void updateOffsets(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
		logger.info("updateOffsets() begin");
		KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) streamSourceConfig;
		KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();
		KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();

		String topicName = kafkaConsumerConfigDTO.getTopicName();
		Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);
		// Get Kafka consumer
		try (KafkaConsumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
			// Fetch Partitions for the topic
			List<PartitionInfo> partitions = consumer.partitionsFor(topicName);
			// Construct partition list for querying the offsets
			List<TopicPartition> topicPartitionList =
					partitions
							.stream()
							.map(partitionInfo -> new TopicPartition(topicName, partitionInfo.partition()))
							.collect(Collectors.toList());
			// Default begin offsets for the partition computed using the default start offset flag and
			// current partition offsets in Kafka
			Map<TopicPartition, Long> defaultBeginOffsetMap;

			KafkaConsumerConfigDTO.DefaultStartOffset offsetIndicator = kafkaConsumerConfigDTO.getDefaultStartOffset();
			switch (offsetIndicator) {
				case latest:
					defaultBeginOffsetMap = consumer.endOffsets(topicPartitionList);
					break;
				case earliest:
					defaultBeginOffsetMap = consumer.beginningOffsets(topicPartitionList);
					break;
				case at_timestamp:
					if (kafkaConsumerConfigDTO.getEarliestOffsetTimestamp() == null) {
						throw new InvalidConfigException("kafkaConsumerConfigDTO->earliestOffsetTimestamp = Null" +
								" which is invalid in conjunction with DefaultOffset = at_timestamp");
					}
					long atTimeStampMillis = kafkaConsumerConfigDTO.getEarliestOffsetTimestamp().getTime();
					defaultBeginOffsetMap = consumer.offsetsForTimes(topicPartitionList
							.stream()
							.collect(Collectors.toMap(
									Function.identity(),
									a -> atTimeStampMillis
									)
							)
					).entrySet()
							.stream()
							.collect(Collectors
									.toMap(e -> new TopicPartition(e.getKey().topic(), e.getKey().partition()),
											e -> e.getValue().offset()));
					break;
				default:
					throw new IllegalArgumentException("Invalid offset Indicator");

			}

			Map<Integer, Long> initialOffsetsAtStreamStart =
					kafkaConsumerConfigDTO.getPartitionOffsets() != null ?
							kafkaConsumerConfigDTO
									.getPartitionOffsets()
									.stream()
									.collect(Collectors.toMap(PartitionOffsetsDTO::getPartition,
											PartitionOffsetsDTO::getStartOffset))
							: new HashMap<>();

			//This is for the case when mgmt plane provides partitions which are not in source
			//For example input partitions {partition: "0", offset: "0"}, {partition: "1", offset: "0"}
			//but only one partition exists in the topic
			if (!initialOffsetsAtStreamStart.isEmpty()) {
				List<Integer> beginOffsetPartitions = new ArrayList<>();
				defaultBeginOffsetMap.keySet()
						.forEach(topicPartition -> beginOffsetPartitions.add(topicPartition.partition()));
				for (Integer inputPartition : initialOffsetsAtStreamStart.keySet()) {
					if (!beginOffsetPartitions.contains(inputPartition)) {
						throw new IllegalArgumentException("Invalid input partition");
					}
				}
			}

			defaultBeginOffsetMap
					.entrySet()
					.forEach(entry -> {
						// Keep the offset value for this partition as the one
						// supplied by Management plane if exists otherwise use the earliest
						Integer partition = entry.getKey().partition();
						if (!initialOffsetsAtStreamStart.containsKey(partition)) {
							initialOffsetsAtStreamStart.put(partition, entry.getValue());
						} else {
							// From management plane we get offset where stream stopped last time,
							// adding 1 so worker will poll from next offset.
							Long offset = initialOffsetsAtStreamStart.get(partition);
							initialOffsetsAtStreamStart.put(partition, offset + 1);
						}
					});
			kafkaConsumerConfigDTO.setPartitionOffsets(
					initialOffsetsAtStreamStart
							.entrySet()
							.stream()
							.map(partitionOffsetEntry -> {
								PartitionOffsetsDTO partitionOffsetsDTO = new PartitionOffsetsDTO();
								partitionOffsetsDTO.setPartition(partitionOffsetEntry.getKey());
								partitionOffsetsDTO.setStartOffset(partitionOffsetEntry.getValue());
								return partitionOffsetsDTO;
							})
							.collect(Collectors.toList()));

		} catch (AuthenticationException | AuthorizationException e) {
			logger.info("updateOffsets()  - failure due to security, topicName: {} ", topicName);

			throw new InvalidConfigException("Topic lookup failed due to security error", e);

		} catch (KafkaException e) {
			logger.info("updateOffsets()  - Kafka Exception, topicName: {} ", topicName);

			throw new InvalidConfigException("Topic lookup failed due to Kafka error", e);

		} catch (IllegalArgumentException e) {
			logger.info("updateOffsets()  - Illegal argument, topicName: {} ", topicName);

			throw new InvalidConfigException("illegal argument", e);
		}
	}

    @Override
    public List<String> getTopics(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        logger.info("getTopics() begin");
        KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) streamSourceConfig;
        KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();

        Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);

        try (KafkaConsumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
            Map<String, List<PartitionInfo>> topicPartitionMap = consumer.listTopics();
            List<String> topics = new ArrayList<>(topicPartitionMap.keySet());
            Collections.sort(topics);

            return topics;

        } catch (AuthenticationException | AuthorizationException ex) {
            String errorMessage = "Get topics failed due to security error. Please check the credentials " +
                    "provided in the request";
            logger.error(errorMessage);
            logger.trace("getTopics() - get topics failed", ex);
            logger.info("getTopics() - get topics failed");

            throw new InvalidKafkaConfigException(errorMessage);

        } catch (KafkaException ex) {
            String errorMessage = "Get topics failed due to Kafka error. Please check the connection details " +
                    "provided in the request";
            logger.error(errorMessage);
            logger.trace("getTopics() - get topics failed", ex);
            logger.info("getTopics() - get topics failed");

            throw new InvalidKafkaConfigException(errorMessage);
        }
    }

}
