package com.teradata.streams.sitecoordinator.util;

import java.io.IOException;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;

public class JsonUtil {

    private static final ObjectMapper obm = new ObjectMapper();

    public static <T> T deserialize(byte[] json, TypeReference<T> typeRef)
	    throws IOException, JsonParseException, JsonMappingException {
	return obm.readValue(json, typeRef);
    }

    public static byte[] serializeAsBytes(Object obj) throws JsonProcessingException {
	return obm.writeValueAsBytes(obj);
    }

    public static <T> T deserialize(byte[] buf, Class<T> valueType) throws IOException {
	return obm.readValue(buf, valueType);
    }

    public static String serializeAsString(Object obj) throws JsonProcessingException {
	return obm.writeValueAsString(obj);
    }

}
