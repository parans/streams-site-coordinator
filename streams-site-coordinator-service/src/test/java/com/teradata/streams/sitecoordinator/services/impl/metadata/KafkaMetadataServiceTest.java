package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.teradata.streams.api.common.external.credentials.details.KafkaCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.services.impl.KafkaLookupService;
import org.junit.Assert;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@ExtendWith(MockitoExtension.class)
public class KafkaMetadataServiceTest {
    @Spy
    @InjectMocks
    private KafkaMetadataService kafkaMetadataService;

    @Mock
    private KafkaLookupService kafkaLookupService;

    String base64EncodedCreds;

    @BeforeEach
    public void setUp() throws IOException {
        base64EncodedCreds = "eyJ1c2VybmFtZSI6IjVZWkwyVEVTTEtKV0o0SUkiLCJwYXNzd29yZCI6InpHZlBJcThxd1NkbU96ZEpERXB1UnRDNnBtYmJEYXU1M253akJWeG9peEt1U0trV0FXVGQwMHZucTlRRlp0eFQifQ==";
        ReflectionTestUtils.setField(kafkaMetadataService, "kafkaLookupService", kafkaLookupService);
    }

    @Test
    public void testGetTopics_success_shouldReturnListOfTopics() throws InvalidConfigException, IOException {
        // Setup
        when(kafkaLookupService.getTopics(any())).thenReturn(getDummyListOfTopics());

        // Execute
        List<String> topics = kafkaMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams());

        // Verify
        Assertions.assertEquals(2, topics.size());
    }

    @Test
    public void testGetTopics_invalidQueryParams_shouldThrowInvalidRequestException() throws InvalidConfigException,
            IOException {
        // Execute and Verify
        Map<String, String> map = getDummyQueryParams();
        map.put("bootstrap_servers", null);
        map.put("system_name", null);
        Assert.assertThrows(InvalidRequestException.class, () -> kafkaMetadataService.getTopics(base64EncodedCreds,
                map));
    }

    @Test
    public void testGetTopics_bootstrapServerMissing_shouldThrowInvalidRequestException() throws InvalidConfigException,
            IOException {

        // Execute and Verify
        Map<String, String> map = getDummyQueryParams();
        map.put("bootstrap_servers", null);
        map.put("system_name", "KAFKA");
        Assert.assertThrows(InvalidRequestException.class, () -> kafkaMetadataService.getTopics(base64EncodedCreds,
                map));
    }

    @Test
    public void testGetTopics_systemNameMissing_shouldThrowInvalidRequestException() throws InvalidConfigException,
            IOException {
        // Execute and Verify
        Map<String, String> map = getDummyQueryParams();
        map.put("bootstrap_servers", "example.com:9092");
        map.put("system_name", null);
        Assert.assertThrows(InvalidRequestException.class, () -> kafkaMetadataService.getTopics(base64EncodedCreds,
                map));
    }

    @Test
    public void testGetKafkaCredentialDetailsDto_shouldReturnKafkaCredentialDetailsDto() throws IOException {
        // Execute
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto =
                kafkaMetadataService.getKafkaCredentialDetailsDto(base64EncodedCreds);

        // Verify
        Assertions.assertNotNull(kafkaCredentialDetailsDto.getUserName());
        Assertions.assertNotNull(kafkaCredentialDetailsDto.getPassword());
    }

    @Test
    public void testGetTopics_credentialMissing_shouldThrowInvalidRequestException() throws IOException {
        String base64EncodedCreds = "eyJ1c2VybmFtZSI6IjVZWkwyVEVTTEtKV0o0SUkiLCJwYXNzd29yZCI6InpHZlBJcThxd1NkbU96ZEpERXB1UnRDNnBtYmJEYXU1M253akJWeG9peEt1U0trV0FXVGQwMHZucTlRRlp0eFQifQ==";
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto = new KafkaCredentialDetailsDto();
        kafkaCredentialDetailsDto.setUserName(null);
        kafkaCredentialDetailsDto.setPassword(null);

        doReturn(kafkaCredentialDetailsDto).when(kafkaMetadataService).getKafkaCredentialDetailsDto(anyString());

        // Execute and Verify
        Assertions.assertThrows(InvalidRequestException.class,
                () -> kafkaMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams()));
    }

    @Test
    public void testGetTopics_usernameMissing_shouldThrowInvalidRequestException() throws IOException {
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto = new KafkaCredentialDetailsDto();
        kafkaCredentialDetailsDto.setUserName(null);
        kafkaCredentialDetailsDto.setPassword("pass");

        doReturn(kafkaCredentialDetailsDto).when(kafkaMetadataService).getKafkaCredentialDetailsDto(anyString());

        // Execute and Verify
        Assertions.assertThrows(InvalidRequestException.class,
                () -> kafkaMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams()));
    }

    @Test
    public void testGetTopics_passwordMissing_shouldThrowInvalidRequestException() throws IOException {
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto = new KafkaCredentialDetailsDto();
        kafkaCredentialDetailsDto.setUserName("user");
        kafkaCredentialDetailsDto.setPassword(null);

        doReturn(kafkaCredentialDetailsDto).when(kafkaMetadataService).getKafkaCredentialDetailsDto(anyString());

        // Execute and Verify
        Assertions.assertThrows(InvalidRequestException.class,
                () -> kafkaMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams()));
    }

    private List<String> getDummyListOfTopics() {
        List<String> topics = new ArrayList<>();
        topics.add("topic1");
        topics.add("topic2");

        return topics;
    }

    private Map<String, String> getDummyQueryParams() {
        Map<String, String> queryParamsMap = new HashMap<>();
        queryParamsMap.put("bootstrap_servers", "example.com:9092");
        queryParamsMap.put("system_name", "kafka-system");
        queryParamsMap.put("type", "KAFKA");

        return queryParamsMap;
    }
}
