package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.constants.ErrorMessageTemplates;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO.KafkaSecurityProtocol;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.PartitionOffsetsDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidKafkaConfigException;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.AuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.text.MessageFormat;
import java.util.*;
import java.util.function.Function;
import java.util.stream.Collectors;

public class KafkaLookupService implements EventStreamingSystemService {
    private static final Logger logger = LoggerFactory.getLogger(KafkaLookupService.class);
    // TODO Evaluate if passing password this is a security vulnerability
    private static final String AUTH_SECRET_KEY = "password";
    private static final String JAAS_SASL_TEMPLATE
            = "org.apache.kafka.common.security.plain.PlainLoginModule required" +
            " username=\"%s\" %s=\"%s\";";
	private static final String START_ERROR_MESSAGE_SCOPE = " (START)";
	private Function<Properties, Consumer<String, String>> consumerProvider;

	public KafkaLookupService(Function<Properties, Consumer<String, String>> consumerProvider) {
		this.consumerProvider = consumerProvider;
	}

	Properties getConnectionProperties(KafkaConnectionConfigDTO kafkaConnectionConfigDTO)
			throws InvalidConfigException {
		Properties kafkaConnectionProperties = new Properties();
		kafkaConnectionProperties.putAll(kafkaConnectionConfigDTO.getExtraConnectionProperties());
		kafkaConnectionProperties.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG,
				kafkaConnectionConfigDTO.getBootstrapServers());
		
		addPropertiesForSecurityProtocol(kafkaConnectionProperties, kafkaConnectionConfigDTO);
		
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
	protected Consumer<String, String> getKafkaConsumer(Properties kafkaConnectionProperties) {
		return consumerProvider.apply(kafkaConnectionProperties);
	}

    @Override
    public void validateConfig(Stream stream) throws InvalidConfigException {
        KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) stream.getSourceConfig();
        KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();
        String topic = kafkaConsumerConfigDTO.getTopicName();

        // Validate that topic exits
        List<String> partitions = getTopicPartitionList(stream.getSourceConfig());
        logger.info("Validated Kafka Config - topic: {}, partitionCount: {}", topic, partitions.size());
    }

	@Override
	public List<String> getTopicPartitionList(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        logger.info("getTopicPartitionCount() begin");
        KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) streamSourceConfig;
        KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();
        KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();
        String topicName = kafkaConsumerConfigDTO.getTopicName();

        Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);

        try (Consumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
            List<PartitionInfo> partitions = consumer.partitionsFor(topicName);
            if (partitions == null) {
				logger.info("getTopicPartitionCount() topic was not found found -topicName: {}", topicName);
                throw new InvalidConfigException(MessageFormat.format(
					ErrorMessageTemplates.KAFKA_TOPIC_NOT_FOUND_ERROR_MESSAGE,
					topicName));
            } else {
				logger.info("getTopicPartitionCount() found partitions -topicName: {}, partitions: {}", topicName,
				partitions);
			}

            return partitions.stream().map(partitionInfo -> Integer.toString(partitionInfo.partition()))
                    .collect(Collectors.toList());

        } catch (AuthenticationException | AuthorizationException e) {
            logger.info("getTopicPartitionCount() - Topic lookup failed due to authenticaion or authorization, topicName: {}, error: {}", topicName, e);
			
            throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.KAFKA_TOPIC_CREDENTIALS_ERROR_MESSAGE,
				topicName));

        } catch (KafkaException e) {
            logger.error("Topic lookup failed, topic name: {}, Kafka error: {}", topicName, e);
			throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
        }
    }

	@Override
	public void updateInitialOffsets(Stream stream, List<String> activePartitions) throws InvalidConfigException {
		logger.info("updateOffsets() begin - streamId: {}, activePartitions: {}", stream.getId(), activePartitions);
		KafkaStreamSourceConfig kafkaStreamSourceConfig = ((KafkaStreamSourceConfig) stream.getSourceConfig());
		KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();
		KafkaConsumerConfigDTO kafkaConsumerConfigDTO = kafkaStreamSourceConfig.getConsumerConfig();

		String topicName = kafkaConsumerConfigDTO.getTopicName();
		Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);
		// Get Kafka consumer
		try (Consumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
			// Construct partition list for querying the offsets
			List<TopicPartition> topicPartitionList =
					activePartitions
							.stream()
							.map(partition -> new TopicPartition(topicName, Integer.parseInt(partition)))
							.collect(Collectors.toList());
			// Default begin offsets for the partition computed using the default start offset flag and
			// current partition offsets in Kafka
			Map<TopicPartition, Long> defaultBeginOffsetMap = new HashMap<>();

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
						logger.error("kafkaConsumerConfigDTO->earliestOffsetTimestamp = Null" +
								" which is invalid in conjunction with DefaultOffset = at_timestamp - streamId: {}", stream.getId());
						throw new InvalidConfigException(MessageFormat.format(
							ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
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
					logger.error("Invalid offset Indicator - streamId: {}", stream.getId());
					throw new InvalidConfigException(MessageFormat.format(
						ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
			}



			Map<Integer, Long> initialOffsetsAtStreamStart =
					kafkaConsumerConfigDTO.getPartitionOffsets() != null ?
							kafkaConsumerConfigDTO
									.getPartitionOffsets()
									.stream()
									.collect(Collectors.toMap(
											e -> Integer.parseInt(e.getPartition()),
											e -> Long.parseLong(e.getStartOffset())
									))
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
								partitionOffsetsDTO.setPartition(String.valueOf(partitionOffsetEntry.getKey()));
								partitionOffsetsDTO.setStartOffset(String.valueOf(partitionOffsetEntry.getValue()));
								return partitionOffsetsDTO;
							})
							.collect(Collectors.toList()));

			kafkaConsumerConfigDTO
					.getPartitionOffsets()
					.stream()
					.forEach(offsetDto -> stream.getStreamStatus().updateLastCommittedOffsets(offsetDto.getPartition(),
							offsetDto.getStartOffset()));

		} catch (AuthenticationException | AuthorizationException e) {
            logger.info("updateOffsets() Topic lookup failed due to authenticaion or authorization - streamId: {} topicName: {}, error: {}", stream.getId(), topicName, e);
			
            throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.KAFKA_TOPIC_CREDENTIALS_ERROR_MESSAGE,
				topicName));
		} catch (KafkaException e) {
			logger.error("updateOffsets() Kafka Exception -  streamID: {}, topicName: {}, error: {}", stream.getId(), topicName, e);
			throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
		} catch (IllegalArgumentException e) {
			logger.error("updateOffsets() Illegal argument - streamID: {}, topicName: {}, error: {}", stream.getId(), topicName, e);

			throw new InvalidConfigException(MessageFormat.format(
				ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
		}
	}

    @Override
    public List<String> getTopics(StreamSourceConfig streamSourceConfig) throws InvalidConfigException {
        logger.info("getTopics() begin");
        KafkaStreamSourceConfig kafkaStreamSourceConfig = (KafkaStreamSourceConfig) streamSourceConfig;
        KafkaConnectionConfigDTO kafkaConnectionConfig = kafkaStreamSourceConfig.getConnectionConfig();

        Properties kafkaConnectionProperties = getConnectionProperties(kafkaConnectionConfig);

        try (Consumer<String, String> consumer = getKafkaConsumer(kafkaConnectionProperties)) {
            Map<String, List<PartitionInfo>> topicPartitionMap = consumer.listTopics();
            List<String> topics = new ArrayList<>(topicPartitionMap.keySet());
            Collections.sort(topics);

            return topics;

        } catch (AuthenticationException | AuthorizationException ex) {
            String errorMessage = ErrorMessageTemplates.KAFKA_LIST_TOPICS_CREDENTIALS_ERROR_MESSAGE;
            logger.error(errorMessage);
            logger.trace("getTopics() - get topics failed", ex);
            logger.info("getTopics() - get topics failed");

            throw new InvalidKafkaConfigException(errorMessage);

        } catch (KafkaException ex) {
            String errorMessage = ErrorMessageTemplates.KAFKA_LIST_TOPICS_CONNECTION_ERROR_MESSAGE;
            logger.error(errorMessage);
            logger.trace("getTopics() - get topics failed", ex);
            logger.info("getTopics() - get topics failed");

            throw new InvalidKafkaConfigException(errorMessage);
        }
    }

	/**
	 * Adds the necessary Kafka properties based for the security protocol in the Kafka config dto
	 * @param kafkaProperties Properties that will be updated
	 * @param configDto Kafka config
	 * @throws InvalidConfigException thrown when the config has values that are missing or unsupported
	 */
	private void addPropertiesForSecurityProtocol(Properties kafkaProperties, KafkaConnectionConfigDTO configDto) throws InvalidConfigException {
		if (configDto.getSecurityProtocol() == null) {
			logger.error("KafkaConnectionConfig->securityProtocol value is null.");
			throw new InvalidConfigException(MessageFormat.format(
					ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
		}

		switch (configDto.getSecurityProtocol()) {
			case PLAINTEXT:
				kafkaProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, 
						KafkaSecurityProtocol.PLAINTEXT.toString());
				break;
			case SASL_SSL:
				addPropertiesForSaslSecurity(kafkaProperties, configDto);
				break;
			case SSL:
				// fall-through to default is intentional
			case SASL_PLAINTEXT:
				// fall-through to default is intentional
			default:
				logger.error("SecurityProtocol {} is not supported", configDto.getSecurityProtocol());
				throw new InvalidConfigException(MessageFormat.format(ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, 
						START_ERROR_MESSAGE_SCOPE));
		}
	}

	/**
	 * Adds the necessary Kafka properties for using a SASL security protocol and mechanism PLAIN. 
	 * @param kafkaConnectionProperties Properties that will be updated
	 * @param configDto KafkaConnectionConfigDTO 
	 * @throws InvalidConfigException thrown when the config DTO doesn't contain the necessary fields for a SASL protocol
	 */
	private void addPropertiesForSaslSecurity(Properties kafkaConnectionProperties, KafkaConnectionConfigDTO configDto) throws InvalidConfigException {
		if (configDto.getSaslMechanism() == null || !"PLAIN".equals(configDto.getSaslMechanism())) {
			logger.error("KafkaConnectionConfig->saslMechanism value invalid. Only SASL mechanism " +
					"value PLAIN is supported");
			throw new InvalidConfigException(MessageFormat.format(
					ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
		}
		
		kafkaConnectionProperties.put(SaslConfigs.SASL_MECHANISM, configDto.getSaslMechanism());
		kafkaConnectionProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, 
				configDto.getSecurityProtocol().toString());
		
		if (null == configDto.getUsername() || null == configDto.getPassword()) {
			logger.error("KafkaConnectionConfig username and/or password are not provided");
			throw new InvalidConfigException(MessageFormat.format(
					ErrorMessageTemplates.UNKNOWN_ERROR_MESSAGE, START_ERROR_MESSAGE_SCOPE));
		}
		
		String jaasCfg = String.format(JAAS_SASL_TEMPLATE,
				configDto.getUsername(),
				AUTH_SECRET_KEY,
				configDto.getPassword());
		kafkaConnectionProperties.put(SaslConfigs.SASL_JAAS_CONFIG, jaasCfg);
	}

}
