package com.teradata.streams.sitecoordinator.models;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.ThroughputConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.ValidatorStreamRequest;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import javax.validation.ConstraintValidatorContext;

import java.io.IOException;
import java.io.InvalidObjectException;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

public class ValidateStreamRequestTest {

    private static final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules()
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private StartStreamRequestDTO startRequest;

    ValidateStreamRequestTest() throws IOException {
        ClassLoader classLoader = MockModels.class.getClassLoader();
        if (classLoader == null) {
            throw new InvalidObjectException("classLoader is null, object represents a primitive type or void.");
        }

        startRequest = mapper.readValue(classLoader
                .getResource("samples/throughput-config.json"), StartStreamRequestDTO.class);
    }

    @Test
    public void testValidatorStreamRequestTestManualConfig() {
        ValidatorStreamRequest vsr = new ValidatorStreamRequest();
        ConstraintValidatorContext cvs = mock(ConstraintValidatorContext.class);
        doNothing().when(cvs).disableDefaultConstraintViolation();
        assertTrue(vsr.isValid(startRequest, cvs));
    }

    @Test
    public void testValidatorStreamRequestTestMultipleCases() {
        ValidatorStreamRequest vsr = new ValidatorStreamRequest();
        ConstraintValidatorContext cvs = mock(ConstraintValidatorContext.class);
        doNothing().when(cvs).disableDefaultConstraintViolation();
        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.AUTO);
        assertTrue(vsr.isValid(startRequest, cvs));

        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        startRequest.getThroughputConfig().getManualConfig().setMaxWorkers(null);
        assertTrue(vsr.isValid(startRequest, cvs));

        ConstraintValidatorContext.ConstraintViolationBuilder cvb = mock(ConstraintValidatorContext.ConstraintViolationBuilder.class);
        when(cvs.buildConstraintViolationWithTemplate(anyString())).thenReturn(cvb);
        when(cvb.addConstraintViolation()).thenReturn(null);

        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        startRequest.getThroughputConfig().getManualConfig().setMaxWorkers(-2);
        assertFalse(vsr.isValid(startRequest, cvs));

        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        startRequest.getThroughputConfig().getManualConfig().setMaxPartitionsPerWorker(0);
        assertFalse(vsr.isValid(startRequest, cvs));

        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        startRequest.getThroughputConfig().getManualConfig().setMaxPartitionsPerWorker(null);
        assertFalse(vsr.isValid(startRequest, cvs));

        startRequest.getThroughputConfig().setScheme(ThroughputConfigDTO.ThroughputScheme.MANUAL);
        startRequest.getThroughputConfig().setManualConfig(null);
        assertFalse(vsr.isValid(startRequest, cvs));

        startRequest.getThroughputConfig().setScheme(null);
        assertFalse(vsr.isValid(startRequest, cvs));
    }


}
