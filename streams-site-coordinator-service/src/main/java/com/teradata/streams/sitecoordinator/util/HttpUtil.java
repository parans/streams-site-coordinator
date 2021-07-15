package com.teradata.streams.sitecoordinator.util;

import com.amazonaws.ResponseMetadata;
import com.teradata.streams.api.client.JwtClient;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import org.apache.http.HttpStatus;
import org.apache.http.client.ServiceUnavailableRetryStrategy;
import org.apache.http.protocol.HttpContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.nio.charset.StandardCharsets;
import java.net.http.HttpResponse;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

@Component("httpUtil")
public class HttpUtil {

    private static final Logger logger = LoggerFactory.getLogger(HttpUtil.class);
    public static final String SC_TIMEOUT_MS_ENV = "SC_TIMEOUT_MS";
    public static final String SC_DEFAULT_TIMEOUT = "5000";

    private static final long DEFAULT_BACKOFF = 1000L;
    private static final int DEFAULT_RETRY_COUNT = 3;

    @Autowired
    private JwtClient jwtClient;

    @Value("${site-coordinator.managementplane.enabled:true}")
    private boolean isManagementPlaneEnabled;

    @Value("${service.user.name}")
    private String serviceUserName;

    @Value("${service.user.password}")
    private String serviceUserPassword;
    
    @Value("${site-coordinator.managementplane.maxbackoffseconds:10}")
    private int maxBackoffSeconds;

    @Value("${site-coordinator.managementplane.request.retries:3}")
    private int retries;

    private final Random random = new Random();

    private final Supplier<String[]> headers = () -> {
        List<String> headersList = new ArrayList<>();
        headersList.add("Content-Type");
        headersList.add(ServiceConstants.APPLICATION_JSON);
        if (isManagementPlaneEnabled) {
            headersList.add("Authorization");
            headersList.add("Bearer " + jwtClient.getAccessToken(serviceUserName, serviceUserPassword));
        }
        return headersList.toArray(new String[0]);
    };

    private final HttpClient internal;

    @Autowired
    public HttpUtil(HttpClient httpClient) {
        internal = httpClient;
    }
    
    public void updateState(String message, String inputPath)
            throws URISyntaxException, IOException, InterruptedException {
        if (message == null) {
            throw new IllegalArgumentException("Trying to send null message");
        }
        Callable<HttpResponse<String>> callable = () -> sendMessage(message, inputPath, "PATCH");
        RetryExecutor<String> exec = new RetryExecutor<>(retries, callable, Collections.emptyList(),
                Arrays.asList(HttpStatus.SC_INTERNAL_SERVER_ERROR,
                        HttpStatus.SC_BAD_GATEWAY,
                        HttpStatus.SC_SERVICE_UNAVAILABLE,
                        HttpStatus.SC_GATEWAY_TIMEOUT),
                maxBackoffSeconds);
        HttpResponse<String> response = null;
        try {
            response = exec.execute();
            if (response.statusCode() != HttpStatus.SC_NO_CONTENT && response.statusCode() != HttpStatus.SC_OK) {
                logger.error("Sending message to coordinator manager failed with response code: {} and response: {}",
                        response.statusCode(), response.body());
                throw new IOException("Sending message to coordinator manager failed with response:" + response.body());
            }
        } catch (Exception e) {
            logger.error("Request to coordinator manager failed",  e);
            throw new IOException("Request to coordinator manager failed", e);
        }
    }

    /**
     * Send a POST request with "message" to URI specified
     * @param message  the message to send 
     * @param uri The URI to send the post message
     * @throws URISyntaxException Exception on URI invalid 
     * @throws IOException Sending failure 
     * @throws InterruptedException  Interruption during sending request
     */
    public void postMessage(String message, String uri)
            throws URISyntaxException, IOException, InterruptedException {
        if (message == null) {
            throw new IllegalArgumentException("Trying to send null message");
        }
        Callable<HttpResponse<String>>callable = () -> sendMessage(message, uri, "POST");
        RetryExecutor<String> exec = new RetryExecutor<>(retries, callable, Collections.emptyList(),
                Arrays.asList(HttpStatus.SC_INTERNAL_SERVER_ERROR,
                        HttpStatus.SC_BAD_GATEWAY,
                        HttpStatus.SC_SERVICE_UNAVAILABLE,
                        HttpStatus.SC_GATEWAY_TIMEOUT),
                maxBackoffSeconds);
        HttpResponse<String> response = null;
        try {
            response = exec.execute();
            if (response.statusCode() != HttpStatus.SC_NO_CONTENT && response.statusCode() != HttpStatus.SC_OK) {
                logger.error("Sending message to coordinator manager failed with response code: {} and response: {}",
                        response.statusCode(), response.body());
                throw new IOException("Sending message to coordinator manager failed with response:" + response.body());
            }
        } catch (Exception e) {
            logger.error("Request to coordinator manager failed:", e);
            throw new IOException("Request to coordinator manager failed", e);
        }
    }

    private HttpResponse<String> sendMessage(String message, String uri, String httpMethod)
            throws URISyntaxException, IOException, InterruptedException {
        logger.info("sendMessage() - inputArg : {}", uri);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(uri)).headers(headers.get())
                .method(httpMethod, BodyPublishers.ofString(message)).build();
        
        HttpResponse<String> response = internal.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() == HttpStatus.SC_UNAUTHORIZED) {
            logger.warn("Request failed with code: {} - {}. evicting invalid token and retrying",
                    response.statusCode(), response.body());

            jwtClient.evictAccessToken();

            HttpRequest retryRequest = HttpRequest.newBuilder()
                    .uri(new URI(uri)).headers(headers.get())
                    .POST(BodyPublishers.ofString(message)).build();

            
            response = internal.send(retryRequest, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        }
        return response;
    }
    
    
    private ServiceUnavailableRetryStrategy serviceUnavailableRetryStrategy = new ServiceUnavailableRetryStrategy() {
        @Override
        public boolean retryRequest(org.apache.http.HttpResponse response, int executionCount, HttpContext context) {
            //Only retry for 500, 502 and 503, refer to error codes here https://kinsta.com/blog/http-status-codes/
            return Arrays.asList(500, 502, 503).stream().anyMatch(code -> {
                return code == response.getStatusLine().getStatusCode();
            }) && executionCount < DEFAULT_RETRY_COUNT;
        }

        @Override
        public long getRetryInterval() {
            return DEFAULT_BACKOFF;
        }
    };

    private class RetryScheduler implements Callable<Boolean> {

        private final String message;
        private final String inputPath;
        private final String httpMethod;
        private final Set<Integer> validStatuses;

        private RetryScheduler(String message, String inputPath, String httpMethod, Set<Integer> validStatuses) {
            this.message = message;
            this.inputPath = inputPath;
            this.httpMethod = httpMethod;
            this.validStatuses = validStatuses;
        }

        @Override
        public Boolean call() throws Exception {
            try {
                sendMessage(message, inputPath, httpMethod);
                return true;
            } catch (IOException | URISyntaxException ex) {
                return false;
            }
        }
    }
}
