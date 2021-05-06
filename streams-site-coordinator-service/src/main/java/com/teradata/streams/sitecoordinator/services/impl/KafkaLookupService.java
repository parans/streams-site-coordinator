package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.SaslConfigs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

@Service
public class KafkaLookupService {
    Logger logger = LoggerFactory.getLogger(KafkaLookupService.class);
    // TODO Evaluate if passing password this is a security vulnerability
    private static final String AUTH_SECRET_KEY = "password";
    private static final String JAAS_SASL_TEMPLATE
            = "org.apache.kafka.common.security.plain.PlainLoginModule required" +
            " username=\"%s\" %s=\"%s\";";

    Properties getConnectionProperties(KafkaConnectionConfigDTO kafkaConnectionConfigDTO) throws InvalidConfigException {
        Properties kafkaConnectionProperties = new Properties();
        kafkaConnectionProperties.putAll(kafkaConnectionConfigDTO.getExtraConnectionProperties());
        kafkaConnectionProperties.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, kafkaConnectionConfigDTO.getBootstrapServers());
        if(kafkaConnectionConfigDTO.getSaslMechanism()!=null){
            if (!"PLAIN".equals(kafkaConnectionConfigDTO.getSaslMechanism())){
                throw new InvalidConfigException("KafkaConnectionConfig->saslMechanism value invalid. Only SASL mechanism" +
                        " value PLAIN is supported");
            }
            kafkaConnectionProperties.put(SaslConfigs.SASL_MECHANISM,kafkaConnectionConfigDTO.getSaslMechanism());
            kafkaConnectionProperties.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, String.valueOf(kafkaConnectionConfigDTO.getSecurityProtocol()));
            if(null == kafkaConnectionConfigDTO.getUsername() ||
            null == kafkaConnectionConfigDTO.getPassword()){
                throw new InvalidConfigException("KafkaConnectionConfig->username/password value is invalid");

            }
            String jaasCfg = String.format(JAAS_SASL_TEMPLATE,
                    kafkaConnectionConfigDTO.getUsername(),
                    AUTH_SECRET_KEY,
                    kafkaConnectionConfigDTO.getPassword());
            kafkaConnectionProperties.put(SaslConfigs.SASL_JAAS_CONFIG, jaasCfg);
        }
        return kafkaConnectionProperties;
    }

    public int getTopicPartitionCount(KafkaConnectionConfigDTO connectionProperties, String topicName) throws InvalidConfigException {
       logger.info("getTopicPartitionCount() begin");

        Properties kafkaConnectionProperties = getConnectionProperties(connectionProperties);

        try (AdminClient admin = AdminClient.create(kafkaConnectionProperties)){
            String clusterId = admin.describeCluster().clusterId().get();
            logger.info("getTopicPartitionCount()  - Connected to Kafka Cluster clusterId: {}", clusterId);

            Map<String, TopicDescription> descriptions = admin.describeTopics(Collections.singleton(topicName)).all().get();

            if (!descriptions.containsKey(topicName)) {
                throw new InvalidConfigException(String.format("Topic not found on remote Kafka Cluster %s - %s ",
                        admin.describeCluster().clusterId().get(),
                        topicName));
            }
            TopicDescription description = descriptions.get(topicName);
            logger.info("getTopicPartitionCount() - Found Topic description {}", description);

            return description.partitions().size();
        } catch (ExecutionException e) {
            logger.info("getTopicPartitionCount()  - Unable to lookup Kafka topic, topicName: {} ",topicName);
            throw new InvalidConfigException("Unable to fetch Kafka Topic Details",e);
        } catch (InterruptedException e){
            Thread.currentThread().interrupt();
            return -1;
        }
    }
}
