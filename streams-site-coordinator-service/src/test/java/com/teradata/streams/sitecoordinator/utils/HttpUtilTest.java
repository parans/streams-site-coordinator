package com.teradata.streams.sitecoordinator.utils;

import com.teradata.streams.api.client.JwtClient;
import com.teradata.streams.sitecoordinator.util.HttpUtil;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ConnectException;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class HttpUtilTest {

    @Mock
    private JwtClient mockJwtClient;
    
    @Mock
    private HttpClient httpClient;
    
    @InjectMocks
    private HttpUtil httpUtil;
    
    @BeforeEach
    void before() {
        ReflectionTestUtils.setField(httpUtil, "maxBackoffSeconds", 5);
        ReflectionTestUtils.setField(httpUtil, "jwtClient", mockJwtClient);
        ReflectionTestUtils.setField(httpUtil, "isManagementPlaneEnabled", true);
        ReflectionTestUtils.setField(httpUtil, "serviceUserName", "user");
        ReflectionTestUtils.setField(httpUtil, "serviceUserPassword", "pass");
        ReflectionTestUtils.setField(httpUtil, "retries", 3);
    }

    @Test
    void testPostMessageWithInvalidPath() throws Exception {

        String URI = "http://testURL";
        String message = "testMessage";

        when(httpClient.send(any(), any()))
                .thenThrow(ConnectException.class);

        assertThrows(IOException.class, () -> httpUtil.postMessage(message, URI));
    }

    @Test
    void testPostMessageWithBodyAsNull() throws Exception {

        String URI = "http://testURL";
        String message = null;

        assertThrows(IllegalArgumentException.class, () -> {
            httpUtil.postMessage(message, URI);
        });
    }

    @Test
    void testPostMessageWithPathNotReachable() throws Exception {

        String URI = "http://testURL.com/";
        String message = "testMessage";

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_BAD_REQUEST);
        doReturn("body".getBytes(StandardCharsets.UTF_8))
                .when(response)
                .body();
        
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        assertThrows(IOException.class, () -> httpUtil.postMessage(message, URI));
    }


    @Test
    void testGetHeaders_ifManagementPlaneDisabled_shouldNotReturnToken() throws Exception {
        // Setup
        ReflectionTestUtils.setField(httpUtil, "isManagementPlaneEnabled", false);

        // Execute
        Field headerField = HttpUtil.class.getDeclaredField("headers");
        headerField.setAccessible(true);
        String[] headers = ((Supplier<String[]>) headerField.get(httpUtil)).get();

        // Verify
        Assertions.assertEquals(2, headers.length);
    }


    @Test
    void testGetHeaders_ifManagementPlaneEnabled_shouldReturnToken() throws Exception {
        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");


        Field headerField = HttpUtil.class.getDeclaredField("headers");
        headerField.setAccessible(true);
        String[] headers = ((Supplier<String[]>) headerField.get(httpUtil)).get();

        Assertions.assertEquals("Bearer JWT_TOKEN", headers[3]);
        Assertions.assertEquals(4, headers.length);
    }

    @Test
    void testUpdateStateWithRetriesWhenClientFails() throws IOException, InterruptedException, URISyntaxException {
        String message = "message";
        String inputPath = "http://example.com";

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        doReturn("body".getBytes(StandardCharsets.UTF_8))
                .when(response)
                .body();
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_INTERNAL_SERVER_ERROR);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());
        
        assertThrows(IOException.class, () -> httpUtil.updateState(message, inputPath));

        verify(httpClient, times(3))
                .send(any(), any());
    }

    @Test
    void testUpdateStateRetriesWithNewTokenWhenClientFailsWith401() throws IOException, InterruptedException {
        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");

        String message = "message";
        String inputPath = "http://example.com";

        doNothing().when(mockJwtClient).evictAccessToken();

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        doReturn("body".getBytes(StandardCharsets.UTF_8))
                .when(response)
                .body();
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_UNAUTHORIZED);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        assertThrows(IOException.class, () -> httpUtil.updateState(message, inputPath));

        verify(httpClient, times(2))
                .send(any(), any());

        verify(mockJwtClient, times(1)).evictAccessToken();
        verify(mockJwtClient, times(2)).getAccessToken(anyString(), anyString());
    }

    @Test
    void testUpdateStateWithRetriesWhenClientSucceeds() throws IOException, InterruptedException, URISyntaxException {
        String message = "message";
        String inputPath = "http://example.com";

        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_NO_CONTENT);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        httpUtil.updateState(message, inputPath);

        verify(httpClient, times(1))
                .send(any(), any());
    }

    @Test
    void testUpdateStateWhenClientSucceeds() throws IOException, InterruptedException, URISyntaxException {
        String message = "message";
        String inputPath = "http://example.com";

        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_OK);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        httpUtil.updateState(message, inputPath);

        verify(httpClient, times(1))
                .send(any(), any());
    }

    @Test
    void testPostMessageWithRetriesWhenClientFails() throws IOException, InterruptedException {
        String message = "message";
        String inputPath = "http://example.com";

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        doReturn("body".getBytes(StandardCharsets.UTF_8))
                .when(response)
                .body();
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_BAD_GATEWAY);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        assertThrows(IOException.class, () -> httpUtil.postMessage(message, inputPath));

        verify(httpClient, times(3))
                .send(any(), any());
    }

    @Test
    void testPostMessageWithRetriesWhenClientSucceeds() throws IOException, InterruptedException, URISyntaxException {
        String message = "message";
        String inputPath = "http://example.com";

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_NO_CONTENT);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        httpUtil.postMessage(message, inputPath);

        verify(httpClient, times(1))
                .send(any(), any());
    }

    @Test
    void testPostMessageWhenClientSucceeds() throws IOException, InterruptedException, URISyntaxException {
        String message = "message";
        String inputPath = "http://example.com";

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_OK);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        httpUtil.postMessage(message, inputPath);

        verify(httpClient, times(1))
                .send(any(), any());
    }

    @Test
    void testPostMessageRetriesWithNewTokenWhenClientFailsWith401() throws IOException, InterruptedException {

        String message = "message";
        String inputPath = "http://example.com";

        doNothing().when(mockJwtClient).evictAccessToken();
        when(mockJwtClient.getAccessToken("user", "pass")).thenReturn("JWT_TOKEN");

        HttpResponse<byte[]> response = (HttpResponse<byte[]>) mock(HttpResponse.class);
        doReturn("body".getBytes(StandardCharsets.UTF_8))
                .when(response)
                .body();
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_UNAUTHORIZED);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());

        assertThrows(IOException.class, () -> httpUtil.postMessage(message, inputPath));

        verify(httpClient, times(2))
                .send(any(), any());

        verify(mockJwtClient, times(1)).evictAccessToken();
        verify(mockJwtClient, times(2)).getAccessToken(anyString(), anyString());
    }
}
