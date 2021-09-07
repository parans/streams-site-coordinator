package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.teradata.streams.api.common.external.credentials.details.KinesisCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.services.impl.KinesisLookupService;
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
public class KinesisMetadataServiceTest {
    @Spy
    @InjectMocks
    private KinesisMetadataService kinesisMetadataService;

    @Mock
    private KinesisLookupService kinesisLookupService;

    String base64EncodedCreds;

    @BeforeEach
    public void setUp() throws IOException {
        base64EncodedCreds = "ewogICJyb2xlX2FybiIgOiAiYXJuOmF3czppYW06OjgzOTM5NjY3NTU3MTpyb2xlL1ZhbnRhZ2Vfc3RyZWFtc19raW5lc2lzX2FjY2VzcyIKfQ==";
        ReflectionTestUtils.setField(kinesisMetadataService, "kinesisLookupService", kinesisLookupService);
    }

    @Test
    public void testGetTopics_success_shouldReturnListOfTopics() throws InvalidConfigException, IOException {
        // Setup
        when(kinesisLookupService.getTopics(any())).thenReturn(getDummyListOfTopics());

        // Execute
        List<String> topics = kinesisMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams());

        // Verify
        Assertions.assertEquals(2, topics.size());
    }

    @Test
    public void testGetTopics_invalidQueryParams_shouldThrowInvalidRequestException() throws InvalidConfigException,
            IOException {
        // Execute and Verify
        Map<String, String> map = getDummyQueryParams();
        map.put("region", null);
        Assert.assertThrows(InvalidRequestException.class, () -> kinesisMetadataService.getTopics(base64EncodedCreds,
                map));
    }

    @Test
    public void testGetKinesisCredentialDetailsDto_shouldReturnKinesisCredentialDetailsDto() throws IOException {
        // Execute
        KinesisCredentialDetailsDto kinesisCredentialDetailsDto =
                kinesisMetadataService.getKinesisCredentialDetailsDto(base64EncodedCreds);

        // Verify
        Assertions.assertNotNull(kinesisCredentialDetailsDto.getRoleArn());
    }

    @Test
    public void testGetTopics_credentialMissing_shouldThrowInvalidRequestException() throws IOException {
        String base64EncodedCreds = "ewogICJyb2xlX2FybiIgOiAiYXJuOmF3czppYW06OjgzOTM5NjY3NTU3MTpyb2xlL1ZhbnRhZ2Vfc3RyZWFtc19raW5lc2lzX2FjY2VzcyIKfQ==";
        KinesisCredentialDetailsDto kinesisCredentialDetailsDto = new KinesisCredentialDetailsDto();
        kinesisCredentialDetailsDto.setRoleArn(null);

        doReturn(kinesisCredentialDetailsDto).when(kinesisMetadataService).getKinesisCredentialDetailsDto(anyString());

        // Execute and Verify
        Assertions.assertThrows(InvalidRequestException.class,
                () -> kinesisMetadataService.getTopics(base64EncodedCreds, getDummyQueryParams()));
    }

    private List<String> getDummyListOfTopics() {
        List<String> topics = new ArrayList<>();
        topics.add("dummyTopic1");
        topics.add("dummyTopic2");

        return topics;
    }

    private Map<String, String> getDummyQueryParams() {
        Map<String, String> queryParamsMap = new HashMap<>();
        queryParamsMap.put("region", "us-west-2");
        queryParamsMap.put("type", "KINESIS");

        return queryParamsMap;
    }
}
