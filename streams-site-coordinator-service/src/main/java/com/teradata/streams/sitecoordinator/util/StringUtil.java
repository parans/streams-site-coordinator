package com.teradata.streams.sitecoordinator.util;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.Base64;

public class StringUtil {
    private StringUtil() { }

    public static String decodeBase64EncodedString(String base64encodedString) {
        byte[] decodedBytes = Base64.getDecoder().decode(base64encodedString);
        return new String(decodedBytes);
    }

    public static <T> T deserializeJson(String json, TypeReference<T> typeRef)
            throws IOException {
        return new ObjectMapper().readValue(json, typeRef);
    }
}
