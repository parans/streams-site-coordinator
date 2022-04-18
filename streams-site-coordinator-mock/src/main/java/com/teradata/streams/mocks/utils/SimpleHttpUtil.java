package com.teradata.streams.mocks.utils;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;
import java.util.logging.Logger;

public class SimpleHttpUtil {
    private static final Logger logger = Logger.getLogger(SimpleHttpUtil.class.getName());

    private final Supplier<String[]> headers = () -> {
        List<String> headersList = new ArrayList<>();
        headersList.add("Content-Type");
        headersList.add("application/json");
        return headersList.toArray(new String[0]);
    };

    public static final long SC_DEFAULT_TIMEOUT = 5000L;
    private final HttpClient internal;

    public SimpleHttpUtil() {
        this.internal = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(SC_DEFAULT_TIMEOUT)).build();
    }

    public HttpResponse<String> sendMessage(String message, String uri, String httpMethod)
            throws URISyntaxException, IOException, InterruptedException {
        logger.info("sendMessage() - inputArg : " + uri);
        HttpRequest request = HttpRequest.newBuilder()
                .uri(new URI(uri)).headers(headers.get())
                .method(httpMethod, HttpRequest.BodyPublishers.ofString(message)).build();

        HttpResponse<String> response = internal.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        return response;
    }
}
