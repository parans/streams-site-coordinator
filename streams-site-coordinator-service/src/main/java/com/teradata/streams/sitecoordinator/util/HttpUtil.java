package com.teradata.streams.sitecoordinator.util;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.function.Supplier;

import org.apache.http.HttpStatus;
import org.apache.http.client.ClientProtocolException;
import org.apache.http.client.ServiceUnavailableRetryStrategy;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.http.protocol.HttpContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component("httpUtil")
public class HttpUtil {
    
    private static Logger logger = LoggerFactory.getLogger(HttpUtil.class);
    public static final String SC_TIMEOUT_MS_ENV = "SC_TIMEOUT_MS";
    public static final String SC_DEFAULT_TIMEOUT = "5000";
    
    private static final long DEFAULT_BACKOFF = 1000L;
    private static final int DEFAULT_RETRY_COUNT = 3;

    private Supplier<String[]> headers = () -> {
        return new String[] { "Content-Type", "application/json" };
    };

    private HttpClient internal;
    
    private long scTimeOutMs;

    public HttpUtil() {
        String to = System.getenv(SC_TIMEOUT_MS_ENV);
        scTimeOutMs = Long.parseLong(to == null || to.isBlank() ? SC_DEFAULT_TIMEOUT : to);
        internal = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(scTimeOutMs)).build();
    }

    public HttpUtil(String timeoutMs) {
        scTimeOutMs = Long.parseLong(timeoutMs);
        internal = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(scTimeOutMs)).build();
        
        HttpClientBuilder.create().build();
    }

    // TODO: Add retry executors
    public void updateState(String message, String inputPath)
            throws URISyntaxException, IOException, InterruptedException {
        if (message == null)
            throw new IllegalArgumentException("Trying to send null message");
        logger.info("sendMessage() - inputArg : {}", inputPath);
        
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(inputPath)).headers(headers.get())
                .method("PATCH", BodyPublishers.ofString(message)).build();

        HttpResponse<byte[]> response = internal.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() != HttpStatus.SC_NO_CONTENT) {
            logger.error("Request failed with code: {} - {}", response.statusCode(), new String(response.body()));
            throw new IOException("Server response:" + new String(response.body()));
        }
    }

    /**
     * Send a POST request with "message" to URI specified
     * @param message  the message to send 
     * @param URI The URI to send the post message
     * @throws URISyntaxException Exception on URI invalid 
     * @throws IOException Sending failure 
     * @throws InterruptedException  Interruption during sending request
     */
    public void postMessage(String message, String URI)
            throws URISyntaxException, IOException, InterruptedException {
        if (message == null)
            throw new IllegalArgumentException("Trying to send null message");
        logger.info("sendMessage() - inputArg : {}", URI);
        
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(URI)).headers(headers.get())
                .POST( BodyPublishers.ofString(message)).build();

        HttpResponse<byte[]> response = internal.send(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() != HttpStatus.SC_NO_CONTENT) {
            logger.error("Request failed with code: {} - {}", response.statusCode(), new String(response.body()));
            throw new IOException("Server response:" + new String(response.body()));
        }
    }
    
    private ServiceUnavailableRetryStrategy serviceUnavailableRetryStrategy = new ServiceUnavailableRetryStrategy() {
        @Override
        public boolean retryRequest(org.apache.http.HttpResponse response, int executionCount, HttpContext context) {
            //Only retry for 500, 502 and 503, refer to error codes here https://kinsta.com/blog/http-status-codes/
             return Arrays.asList(500, 502, 503).stream().anyMatch( code -> {
                 return code == response.getStatusLine().getStatusCode();
             }) && executionCount < DEFAULT_RETRY_COUNT;
        }
        
        @Override
        public long getRetryInterval() {
            return DEFAULT_BACKOFF;
        }
    };
    
    public void function(String message) throws ClientProtocolException, IOException {
        CloseableHttpClient client = HttpClientBuilder.create()
                .setServiceUnavailableRetryStrategy(serviceUnavailableRetryStrategy)
                .build();
        
        HttpPost httpPost = new HttpPost("http://www.example.com");
        
        StringEntity entity = new StringEntity(message);
        httpPost.setEntity(entity);
        httpPost.setHeader("Accept", "application/json");
        httpPost.setHeader("Content-type", "application/json");

        CloseableHttpResponse response = client.execute(httpPost);
        client.close();
    }
}
