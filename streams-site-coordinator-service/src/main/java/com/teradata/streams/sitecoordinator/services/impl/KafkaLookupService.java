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

@Service
public class KafkaLookupService {
    Logger logger = LoggerFactory.getLogger(KafkaLookupService.class);


    public int getTopicPartitionCount(KafkaConnectionConfigDTO connectionProperties, String topicName) throws Exception {
        AdminClient admin = null;
        Properties p = new Properties();
        p.putAll(connectionProperties.getExtraConnectionProperties());
        p.put("bootstrap.servers",connectionProperties.getBootstrapServers());
        // @TODO add security config
        try {
            admin = AdminClient.create(p);
            logger.info("Connected to Kafka Cluster {}",admin.describeCluster().clusterId().get());
            TopicDescription result = admin.describeTopics(Collections.singleton(topicName)).all().get().get(topicName);

            Map<String, TopicDescription> descriptions = admin.describeTopics(Collections.singleton(topicName)).all().get();

            if (!descriptions.containsKey(topicName)) {
                throw new InvalidConfigException(String.format("Topic not found on remote Kafka Cluster %s - %s ",
                        admin.describeCluster().clusterId().get(),
                        topicName));
            }
            TopicDescription description = descriptions.get(topicName);
            logger.info("Found Topic description {}",description);

            return description.partitions().size();
        } finally {
            if (admin != null) admin.close();
            logger.info("Disconnected from Kafka");
        }
    }
}
