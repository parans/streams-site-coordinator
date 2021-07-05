package com.teradata.streams.sitecoordinator.util;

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
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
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

    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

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
        sendMessage(message, inputPath, "PATCH", Set.of(HttpStatus.SC_NO_CONTENT));
    }
    
    public void updateState(String message, String inputPath, int retries)
            throws URISyntaxException, IOException, InterruptedException {
        for (int attempts = 0; attempts < retries; attempts++) {
            int delay = Math.min(attempts*attempts + random.nextInt(maxBackoffSeconds), maxBackoffSeconds);
            logger.debug("Delaying PATCH to {} by {} seconds", inputPath, delay);
            RetryScheduler retry = new RetryScheduler(message, inputPath, "PATCH", 
                    Set.of(HttpStatus.SC_NO_CONTENT));
            ScheduledFuture<Boolean> result = executor.schedule(retry, delay, TimeUnit.SECONDS);
            try {
                if (result.get() != null && result.get()) {
                    return;
                }
            } catch (InterruptedException | ExecutionException ex) {
                Thread.currentThread().interrupt();
                throw new IOException(ex.getCause());
            }
        }
        throw new IOException("Failed to complete request in " + retries + " retries");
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
        sendMessage(message, uri, "POST", Set.of(HttpStatus.SC_NO_CONTENT, HttpStatus.SC_OK));
    }
    
    public void postMessage(String message, String uri, int retries)
            throws URISyntaxException, IOException, InterruptedException {
        for (int attempts = 0; attempts < retries; attempts++) {
            int delay = Math.min(attempts*attempts + random.nextInt(maxBackoffSeconds), maxBackoffSeconds);
            logger.debug("Delaying POST to {} by {} seconds", uri, delay);
            RetryScheduler retry = new RetryScheduler(message, uri, "POST",
                    Set.of(HttpStatus.SC_NO_CONTENT, HttpStatus.SC_OK));
            ScheduledFuture<Boolean> result = executor.schedule(retry, delay, TimeUnit.SECONDS);
            try {
                if (result.get() != null && result.get()) {
                    return;
                }
            } catch (InterruptedException | ExecutionException ex) {
                Thread.currentThread().interrupt();
                throw new IOException(ex.getCause());
            }
        }
        throw new IOException("Failed to complete request in " + retries + " retries");
    }
    
    private void sendMessage(String message, String uri, String httpMethod, Set<Integer> validStatuses) 
            throws URISyntaxException, IOException, InterruptedException {
        if (message == null)
            throw new IllegalArgumentException("Trying to send null message");
        logger.info("sendMessage() - inputArg : {}", uri);

        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(uri)).headers(headers.get())
                .method(httpMethod, BodyPublishers.ofString(message)).build();

        HttpResponse<byte[]> response = internal.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (!validStatuses.contains(response.statusCode())) {

            String responseString = Arrays.toString(response.body());

            if (response.statusCode() == HttpStatus.SC_UNAUTHORIZED) {
                logger.error("Request failed with code: {} - {}. evicting invalid token and retrying",
                        response.statusCode(), responseString);

                jwtClient.evictAccessToken();

                HttpRequest retryRequest = HttpRequest.newBuilder()
                        .uri(new URI(uri)).headers(headers.get())
                        .POST(BodyPublishers.ofString(message)).build();

                response = internal.send(retryRequest, HttpResponse.BodyHandlers.ofByteArray());
            }
            if (response.statusCode() != HttpStatus.SC_NO_CONTENT && response.statusCode() != HttpStatus.SC_OK) {
                logger.error("Sending message to coordinator manager failed with response code: {} and response: {}",
                        response.statusCode(), responseString);
                throw new IOException("Sending message to coordinator manager failed with response:" + responseString);
            }
        }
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
                sendMessage(message, inputPath, httpMethod, validStatuses);
                return true;
            } catch (IOException | URISyntaxException ex) {
                return false;
            }
        }
    }
}
