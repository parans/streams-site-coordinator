package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@Slf4j
public class KinesisLookupService implements EventStreamingSystemService {

    public void validateConfig(Stream stream) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");
    }

    public List<String> getTopics(StreamSourceConfig streamSourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public void updateOffsets(StreamSourceConfig sourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");

    }

    public int getTopicPartitionCount(StreamSourceConfig sourceConfig) {
        throw new UnsupportedOperationException("KinesisLookupService method not implemented");
    }
}
