package com.teradata.streams.sitecoordinator.examples;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.TopicListing;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.PartitionInfo;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

/**
 * Examples of some of the operations we might want to do using the Kafka SDK
 */
public class KafkaExamples {
    private Consumer<?, byte[]> consumer;    // TODO: instantiate
    private Admin adminClient;            // TODO: instantiate

    public void testStreamingSystem() {
        adminClient.describeCluster(); // TODO: run this and check for exceptions?  or does just instantiating the KafkaConsumer test the connection?
    }

    public List<String> listTopicsInStreamingSystem() {
        ListTopicsResult topics = adminClient.listTopics();
        try {
            Collection<TopicListing> listings = topics.listings().get();
            return listings.stream()
                    .filter(topic -> !topic.isInternal())
                    .map(topic -> topic.name())
                    .collect(Collectors.toList());
        } catch (InterruptedException | ExecutionException e) {
            // TODO: log and rethrow
            return Collections.emptyList();
        }


    }

    // PartitionInfo includes a partition number and the nodes it was found on
    public List<PartitionInfo> listPartitionsInTopic(String topic) {
        return consumer.partitionsFor(topic);
    }

}
