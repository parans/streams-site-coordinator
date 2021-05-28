package com.teradata.streams.sitecoordinator.utils;

import com.teradata.streams.api.client.JwtClient;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.util.function.Supplier;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class HttpUtilTest {

    @Mock
    private JwtClient mockJwtClient;

    @Test
    public void testPostMessageWithInvalidPath() throws Exception {

        String URI = "http://testURL";
        String message = "testMessage";

        var httpUtil = new HttpUtil();

        assertThrows(ConnectException.class, () -> {
            httpUtil.postMessage(message, URI);
        });
    }

    @Test
    public void testPostMessageWithBodyAsNull() throws Exception {

        String URI = "http://testURL";
        String message = null;

        var httpUtil = new HttpUtil();

        assertThrows(IllegalArgumentException.class, () -> {
            httpUtil.postMessage(message, URI);
        });
    }

    @Test
    public void testPostMessageWithPathNotReachable() throws Exception {

        String URI = "http://testURL.com/";
        String message = "testMessage";

        var httpUtil = new HttpUtil();

        assertThrows(IOException.class, () -> {
            httpUtil.postMessage(message, URI);
        });
    }


    @Test
    public void testGetHeaders_ifManagementPlaneDisabled_shouldNotReturnToken() throws Exception {
        // Setup
        HttpUtil httpUtil = new HttpUtil();
        ReflectionTestUtils.setField(httpUtil, "jwtClient", mockJwtClient);
        ReflectionTestUtils.setField(httpUtil, "isManagementPlaneEnabled", false);

        // Execute
        Field headerField = HttpUtil.class.getDeclaredField("headers");
        headerField.setAccessible(true);
        String[] headers = ((Supplier<String[]>) headerField.get(httpUtil)).get();

        // Verify
        assertEquals(2, headers.length);
    }


    @Test
    public void testGetHeaders_ifManagementPlaneEnabled_shouldReturnToken() throws Exception {
        HttpUtil httpUtil = new HttpUtil("10000");

        ReflectionTestUtils.setField(httpUtil, "jwtClient", mockJwtClient);
        ReflectionTestUtils.setField(httpUtil, "isManagementPlaneEnabled", true);
        ReflectionTestUtils.setField(httpUtil, "serviceUserName", "user");
        ReflectionTestUtils.setField(httpUtil, "serviceUserPassword", "pass");
        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");


        Field headerField = HttpUtil.class.getDeclaredField("headers");
        headerField.setAccessible(true);
        String[] headers = ((Supplier<String[]>) headerField.get(httpUtil)).get();

        assertEquals("Bearer JWT_TOKEN", headers[3]);
        assertEquals(4, headers.length);
    }


}
