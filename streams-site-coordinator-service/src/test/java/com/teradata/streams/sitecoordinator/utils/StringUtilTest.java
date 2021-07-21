package com.teradata.streams.sitecoordinator.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.teradata.streams.api.common.external.credentials.details.TdDatabaseCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.util.StringUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class StringUtilTest {

    @Test
    void testDecodeBase64EncodedString_success() throws Exception {
        String testCred = "{\"user\":\"dbc\",\"password\":\"dbc\"}";
        String base64EncodedString = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";

        // execute
        String decodedCreds = StringUtil.decodeBase64EncodedString(base64EncodedString);

        //verify
        Assertions.assertEquals(testCred, decodedCreds);
    }


    @Test
    void testDeserializeJson_success() throws Exception {
        String testCred = "{\"user\":\"test_user\",\"password\":\"test_password\"}";

        // execute
        TdDatabaseCredentialDetailsDto tdDatabaseCredentialDetailsDto = StringUtil.deserializeJson(testCred,
                new TypeReference<TdDatabaseCredentialDetailsDto>() {});

        //verify
        Assertions.assertEquals("test_user",tdDatabaseCredentialDetailsDto.getUserName());
        Assertions.assertEquals("test_password",tdDatabaseCredentialDetailsDto.getPassword());

    }
}
