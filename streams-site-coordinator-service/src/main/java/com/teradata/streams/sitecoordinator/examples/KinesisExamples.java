package com.teradata.streams.sitecoordinator.examples;

import com.amazonaws.services.kinesis.AmazonKinesis;
import com.amazonaws.services.kinesis.model.ListShardsRequest;
import com.amazonaws.services.kinesis.model.ListShardsResult;
import com.amazonaws.services.kinesis.model.ListStreamsResult;
import com.amazonaws.services.kinesis.model.Shard;

import java.util.List;

/**
 * Examples of some of the operations we might want to do using the Kinesis SDK
 */
public class KinesisExamples {
    private AmazonKinesis kinesis;    // TODO instantiate

    public void testStreamingSystem() {
        // TODO: does instantiating the client test the connection?
    }

    public List<String> listTopicsInStreamingSystem() {
        ListStreamsResult topics = kinesis.listStreams();
        return topics.getStreamNames();
    }

    // Shard contains shardId, parentshardId, adjacentParentShardId, hashKeyRange, and sequenceNumberRange
    public List<Shard> listPartitionsInTopic(String topic) {
        ListShardsRequest request = new ListShardsRequest().withStreamName(topic);
        ListShardsResult shards = kinesis.listShards(request);
        return shards.getShards();
    }

}