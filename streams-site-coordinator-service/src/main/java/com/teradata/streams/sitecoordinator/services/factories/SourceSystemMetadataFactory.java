package com.teradata.streams.sitecoordinator.services.factories;

import com.teradata.streams.sitecoordinator.services.impl.metadata.KafkaMetadataService;
import com.teradata.streams.sitecoordinator.services.impl.metadata.SourceSystemMetadataService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class SourceSystemMetadataFactory {

    @Autowired
    private KafkaMetadataService kafkaMetadataService;

    public SourceSystemMetadataService getMetadataService(String systemType) {

        // TODO: Change to switch case when we have many system types
        if ("KAFKA".equals(systemType)) {
            return kafkaMetadataService;
        }

        throw new UnsupportedOperationException("Cannot perform the operation because system type is invalid.");
    }
}
