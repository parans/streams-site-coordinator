package com.teradata.streams.sitecoordinator.services;

import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Provides interface for interacting with the source - Event Streaming system (Kafka, Kinesis etc).
 *
 * @author ac250095
 */
@Service
public interface EventStreamingSystemService {


    /**
     * Checks if the connection and consumer configurations of the Event streaming system are valid.
     *
     * @param stream contains connection config and consumer config details of the source system
     */
    void validateConfig(Stream stream) throws InvalidConfigException;

    /**
     * Returns list of topics from the Event streaming system.
     *
     * @param streamSourceConfig contains connection config details of the source - Event streaming system
     */
    List<String> getTopics(StreamSourceConfig streamSourceConfig) throws InvalidConfigException;


    /**
     * Creates or Updates partition consume offsets in ..ConsumerConfigDTO from values
     * supplied from Management Plane i.e. incoming request and other set of values
     * available form current topic offsets in the source system.
     *
     * @param sourceConfig contains source connection properties
     */
    void updateOffsets(StreamSourceConfig sourceConfig) throws InvalidConfigException;


    /**
     * Returns the number of partitions/shards available in the Event streaming system topic.
     *
     * @param sourceConfig contains source connection properties
     * @return
     */
    List<String> getTopicPartitionList(StreamSourceConfig sourceConfig) throws InvalidConfigException;
}
