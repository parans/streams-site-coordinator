package com.teradata.streams.sitecoordinator.util;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.security.authentication.BadCredentialsException;

import java.util.Base64;

public class HeaderUtil {
    private static final ObjectMapper objectMapper = new ObjectMapper();

    private HeaderUtil() { }

    public static String base64Decode(String base64encodedString) {
        byte[] decodedBytes = Base64.getDecoder().decode(base64encodedString);
        return new String(decodedBytes);
    }

    public static <T> T deserializeXAuthCredentialsHeader(String base64EncodedJsonString, TypeReference<T> typeReference) {
        try {
            String decodedAuthCredentialJson = HeaderUtil.base64Decode(base64EncodedJsonString);
            return objectMapper.readValue(decodedAuthCredentialJson, typeReference);
        } catch (Exception e) {
            throw new BadCredentialsException("X-Auth-Credentials header is missing or invalid. Access Denied.");
        }
    }
}
