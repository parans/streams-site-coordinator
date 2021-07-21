package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.UnsupportedOperationException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.junit.Assert.assertThrows;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
class SystemMetadataServiceImplTest {

    @InjectMocks
    private SystemMetadataServiceImpl systemMetadataService;


    @Test
    public void testGetTables_shouldThrowOperationNotSupportedException() {

        // Execute
        Exception exception =
                assertThrows(UnsupportedOperationException.class, () ->
                        systemMetadataService.getSqleTables(new TeradataConnectionConfDTO(), "test_database"));
        Assertions.assertEquals("Operation not supported", exception.getMessage());


    }


}
