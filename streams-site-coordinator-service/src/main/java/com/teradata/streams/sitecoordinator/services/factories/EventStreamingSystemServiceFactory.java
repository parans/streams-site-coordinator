package com.teradata.streams.sitecoordinator.services.factories;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.services.impl.KinesisLookupService;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class EventStreamingSystemServiceFactory {

    @Autowired
    KinesisLookupService kinesisLookupService;

    /**
     * Returns the Concrete implementations of this interface based on the type of the source - Event Streaming System
     * (Kafka, Kinesis etc..)
     *
     * @param systemType - Event streaming system type
     */
    public EventStreamingSystemService get(StartStreamRequestDTO.SystemType systemType) {
        if(StartStreamRequestDTO.SystemType.KAFKA == systemType) {
            // TODO: return KafkaLookupService
            throw new UnsupportedOperationException("KafkaLookupService is not implemented");
        }

        // SystemType is an enum and has only two possible values => KINESIS, KAFKA
        // so returning Kinesis if not Kafka
        return kinesisLookupService;
    }

}
