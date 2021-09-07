package com.teradata.streams.sitecoordinator.services.impl.metadata;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class SourceSystemMetadataFactory {

    @Autowired
    private KafkaMetadataService kafkaMetadataService;

    @Autowired
    private KinesisMetadataService kinesisMetadataService;

    public SourceSystemMetadataService getMetadataService(String systemType) {

        switch (systemType) {
            case "KAFKA":
                return kafkaMetadataService;
            case "KINESIS":
                return kinesisMetadataService;
            default:
                throw new UnsupportedOperationException("Cannot perform the operation because system type is invalid.");
        }

    }
}
