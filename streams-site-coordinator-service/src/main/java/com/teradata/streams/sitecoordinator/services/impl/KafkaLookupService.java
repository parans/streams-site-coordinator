package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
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


    public int getTopicPartitionCount(KafkaConnectionConfigDTO connectionProperties, String topicName) throws InvalidConfigException {
       logger.info("getTopicPartitionCount() begin");
        AdminClient admin = null;
        Properties p = new Properties();
        p.putAll(connectionProperties.getExtraConnectionProperties());
        p.put("bootstrap.servers", connectionProperties.getBootstrapServers());
        // @TODO add security config
        admin = AdminClient.create(p);

        try {
            String clusterId = admin.describeCluster().clusterId().get();
            logger.info("getTopicPartitionCount()  - Connected to Kafka Cluster clusterId: {}", clusterId);

            TopicDescription result = admin.describeTopics(Collections.singleton(topicName)).all().get().get(topicName);

            Map<String, TopicDescription> descriptions = admin.describeTopics(Collections.singleton(topicName)).all().get();

            if (!descriptions.containsKey(topicName)) {
                throw new InvalidConfigException(String.format("Topic not found on remote Kafka Cluster %s - %s ",
                        admin.describeCluster().clusterId().get(),
                        topicName));
            }
            TopicDescription description = descriptions.get(topicName);
            logger.info("getTopicPartitionCount() - Found Topic description {}", description);

            return description.partitions().size();
        } catch (InterruptedException | ExecutionException e) {
            logger.warn("getTopicPartitionCount()  - Unable to lookup Kafka topic, topicName: {} ",topicName ,e);
            throw new InvalidConfigException("Unable to fetch Kafa Topic Details",e);
        } finally {
            if (admin != null) admin.close();
            logger.info("getTopicPartitionCount() - Disconnected from Kafka");
        }
    }
}
