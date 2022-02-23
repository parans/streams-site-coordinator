package com.teradata.streams.sitecoordinator.services.impl.mock;

import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Extended MockConsumer to pre-populate it with mock data and
 * provide a consistent constructor with the main KafkaConsumer
 */

public class MockKafkaConsumer extends MockConsumer {

    Map<String, Function<String, List<PartitionInfo>>> partitionInfoLambdaMap;
    Map<String, Function<String, Map<TopicPartition, Long>>> beginOffsetLambdaMap;
    Map<String, Function<String, Map<TopicPartition, Long>>> endOffsetLambdaMap;

    private void init() {
        partitionInfoLambdaMap.put("perf10P200B", topic -> {
            List<PartitionInfo> list = new ArrayList<>();
            Node l1 =  new Node(1, "host1", 9092);
            Node l2 =  new Node(2, "host2", 9092);
            Node l3 =  new Node(3, "host3", 9092);

            Node[] replicas = new Node[]{l1, l2, l3};
            PartitionInfo p1Info = new PartitionInfo("perf10P200B", 1, l1, replicas, replicas);
            PartitionInfo p2Info = new PartitionInfo("perf10P200B", 2, l2, replicas, replicas);
            PartitionInfo p3Info = new PartitionInfo("perf10P200B", 3, l3, replicas, replicas);
            list.add(p1Info);
            list.add(p2Info);
            list.add(p3Info);
            return list;
        });

        beginOffsetLambdaMap.put("perf10P200B", topic -> {
            return partitionInfoLambdaMap.get(topic).apply(topic)
                    .stream()
                    .collect(Collectors.toMap(entry -> {
                        return new TopicPartition(topic, entry.partition());
                    }, entry -> 0L));
        });

        endOffsetLambdaMap.put("perf10P200B", topic -> {
            return partitionInfoLambdaMap.get(topic).apply(topic)
                    .stream()
                    .collect(Collectors.toMap(entry -> {
                        return new TopicPartition(topic, entry.partition());
                    }, entry -> 0L));
        });
    }

    public MockKafkaConsumer(OffsetResetStrategy offsetResetStrategy) {
        super(offsetResetStrategy);
    }

    /**
     * TODO: Properties argument is intentionally unused to provide a common
     */
    public MockKafkaConsumer(Properties properties) {
        this(OffsetResetStrategy.NONE);
        partitionInfoLambdaMap = new HashMap<>();
        beginOffsetLambdaMap = new HashMap<>();
        init();
        partitionInfoLambdaMap.entrySet().stream().forEach(entry -> {
            updatePartitions(entry.getKey(), entry.getValue().apply(entry.getKey()));
            updateBeginningOffsets(beginOffsetLambdaMap.get(entry.getKey()).apply(entry.getKey()));
            updateEndOffsets(endOffsetLambdaMap.get(entry.getKey()).apply(entry.getKey()));
        });
    }
}