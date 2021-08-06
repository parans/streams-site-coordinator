package com.teradata.streams.sitecoordinator.utils;

import com.fasterxml.jackson.core.type.TypeReference;
import com.teradata.streams.api.common.external.credentials.details.TdDatabaseCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.util.HeaderUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.BadCredentialsException;


import static org.junit.Assert.assertThrows;

@ExtendWith(MockitoExtension.class)
public class HeaderUtilTest {

    @Test
    void testDecodeBase64EncodedString_success() throws Exception {
        String testCred = "{\"user\":\"dbc\",\"password\":\"dbc\"}";
        String base64EncodedString = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";

        // execute
        String decodedCreds = HeaderUtil.base64Decode(base64EncodedString);

        //verify
        Assertions.assertEquals(testCred, decodedCreds);
    }

    @Test
    void testDeserializeXAuthCredentialsHeader_success() throws Exception {
        String base64EncodedJsonString = "eyJ1c2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";

        // execute
        TdDatabaseCredentialDetailsDto tdDbCredentials = HeaderUtil.deserializeXAuthCredentialsHeader(base64EncodedJsonString,
                new TypeReference<TdDatabaseCredentialDetailsDto>() {});

        //verify
        Assertions.assertEquals("dbc", tdDbCredentials.getUserName());
        Assertions.assertEquals("dbc", tdDbCredentials.getPassword());
    }

    @Test
    void testDeserializeXAuthCredentialsHeader_anyException_shouldThrowAccessDeniedException() throws Exception {
        String base64EncodedJsonString = "ey2VyIjoiZGJjIiwicGFzc3dvcmQiOiJkYmMifQ==";

        // execute
       Exception ex = assertThrows(BadCredentialsException.class,
                () -> HeaderUtil.deserializeXAuthCredentialsHeader(base64EncodedJsonString,
                new TypeReference<TdDatabaseCredentialDetailsDto>() {}));

        //verify
        Assertions.assertEquals("X-Auth-Credentials header is missing or invalid. Access Denied.", ex.getMessage());
    }
}
