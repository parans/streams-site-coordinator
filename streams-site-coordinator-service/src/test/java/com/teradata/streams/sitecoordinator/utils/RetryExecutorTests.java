package com.teradata.streams.sitecoordinator.utils;

import com.teradata.streams.sitecoordinator.util.RetryExecutor;
import org.apache.http.HttpStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.Callable;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
public class RetryExecutorTests {

    @Mock
    private HttpClient httpClient;

    @Test
    void testRetryExecutor() throws Exception {

        String uri = "http://testURL";
        String message = "testMessage";
        Callable<HttpResponse<String>> callable = () -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(uri))
                    .method("POST", HttpRequest.BodyPublishers.ofString(message)).build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response;
        };


        RetryExecutor<String> exec = new RetryExecutor<String>(2, callable, Collections.emptyList(),
                Arrays.asList(HttpStatus.SC_INTERNAL_SERVER_ERROR,
                        HttpStatus.SC_BAD_GATEWAY,
                        HttpStatus.SC_SERVICE_UNAVAILABLE,
                        HttpStatus.SC_GATEWAY_TIMEOUT),
                5);
        HttpResponse<String> response = (HttpResponse<String>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_INTERNAL_SERVER_ERROR);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());
        exec.execute();
        verify(httpClient, times(2))
                .send(any(), any());
    }

    @Test
    void testRetryExecutorNoRetries() throws Exception {

        String uri = "http://testURL";
        String message = "testMessage";
        Callable<HttpResponse<String>> callable = () -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(uri))
                    .method("POST", HttpRequest.BodyPublishers.ofString(message)).build();
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            return response;
        };


        RetryExecutor<String> exec = new RetryExecutor<String>(5, callable, Collections.emptyList(),
                Arrays.asList(HttpStatus.SC_INTERNAL_SERVER_ERROR,
                        HttpStatus.SC_BAD_GATEWAY,
                        HttpStatus.SC_SERVICE_UNAVAILABLE,
                        HttpStatus.SC_GATEWAY_TIMEOUT),
                10);
        HttpResponse<String> response = (HttpResponse<String>) mock(HttpResponse.class);
        when(response.statusCode())
                .thenReturn(HttpStatus.SC_BAD_REQUEST);
        doReturn(response)
                .when(httpClient)
                .send(any(), any());
        exec.execute();
        verify(httpClient, times(1))
                .send(any(), any());
    }
}
