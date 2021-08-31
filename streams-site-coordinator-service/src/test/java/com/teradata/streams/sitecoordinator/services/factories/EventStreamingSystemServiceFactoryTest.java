package com.teradata.streams.sitecoordinator.services.factories;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import com.teradata.streams.sitecoordinator.services.impl.KinesisLookupService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;

@ExtendWith(MockitoExtension.class)
class EventStreamingSystemServiceFactoryTest {

    @InjectMocks
    EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

    @BeforeEach
    public void setUp() {
        ReflectionTestUtils.setField(eventStreamingSystemServiceFactory, "kinesisLookupService",
                new KinesisLookupService());
    }

    @Test
    void testGet_systemTypeKafka_throwsUnsupportedOperationException() {
        assertThrows(UnsupportedOperationException.class, () -> eventStreamingSystemServiceFactory.get(
                StartStreamRequestDTO.SystemType.KAFKA));
    }


    @Test
    void testGet_systemTypeKinesis_returnsKinesisLookupServiceInstance() {
       assertEquals(KinesisLookupService.class,
               eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KINESIS).getClass());
    }
    
}
