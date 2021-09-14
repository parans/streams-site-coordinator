package com.teradata.streams.sitecoordinator.util;

import java.io.IOException;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;

public class JsonUtil {

    private static final ObjectMapper obm = new ObjectMapper()
            .findAndRegisterModules()
            // Config to (de)serialize ISO UTC timpestamp in json to an Instant object.
            // Without this config, "2016-04-04T19:58:46.480Z" will be deserialized
            // as {"nano":480000000,"epochSecond":1459799926}} .
            // Refer: https://stackoverflow.com/questions/57692096/com-fasterxml-jackson-databind-exc-invaliddefinitionexceptioncannot-construct-i
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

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
