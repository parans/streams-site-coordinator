package com.teradata.streams.sitecoordinator.util;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;

/**
 * author: sp186129
 * Custom retry executor, retries on retryable status codes and retryable exceptions
 */
interface Jitter {
    long backOff(int val);
}

class ExponentialBackOff implements Jitter {
    Random random;
    int maxBackoffSeconds;

    ExponentialBackOff(int maxBackoffSeconds) {
        random = new Random();
        this.maxBackoffSeconds = maxBackoffSeconds;
    }
    @Override
    public long backOff(int attempts) {
        return Math.min(attempts*attempts + random.nextInt(maxBackoffSeconds), maxBackoffSeconds);
    }
}

public class RetryExecutor<T> {
    private static final Logger logger = LoggerFactory.getLogger(RetryExecutor.class);
    private int retries;
    private Callable<HttpResponse<T>> callable;
    private List<Class<?>> retryableExceptions;
    private List<Integer> retryableStatusCodes;
    private Jitter jitter;
    private int maxBackOffSeconds;

    public RetryExecutor(int retries, Callable<HttpResponse<T>> callable, List<Class<?>> retryableExceptions,
                  List<Integer> retryableStatusCodes, int maxBackOffSeconds) {
        this.retries = retries;
        this.callable = callable;
        this.retryableExceptions = retryableExceptions;
        this.retryableStatusCodes = retryableStatusCodes;
        this.maxBackOffSeconds = maxBackOffSeconds;
        this.jitter = new ExponentialBackOff(maxBackOffSeconds);
    }

    boolean isRetryableException(Exception e) {
        final Class<?> c = e.getClass();
        return retryableExceptions.stream().anyMatch(re -> c.equals(re));
    }

    boolean isRetryableStatusCode(HttpResponse<T> response) {
        return retryableStatusCodes.stream().anyMatch(code -> code == response.statusCode());
    }

    public HttpResponse<T> execute() throws Exception {
        HttpResponse<T> val = null;
        for (int attempts = 1; attempts <= retries; attempts++) {
            logger.debug("Retry attempt:" + attempts);
            try {
                val = callable.call();
                if(!isRetryableStatusCode(val) || attempts == retries) {
                    break;
                }
                logger.debug("Received status code:{}", val.statusCode());
            } catch (Exception e) {
                if (!isRetryableException(e) || attempts == retries) {
                    throw e;
                }
            }
            long delay = jitter.backOff(attempts);
            logger.debug("Next attempt in {} seconds", delay);
            Thread.sleep(delay*1000);
        }
        return val;
    }

    public static void main(String[] args) {
        boolean exception = true;
        int retries = 3;
        Callable<HttpResponse<String>> callable = () -> {
            System.out.println("Starting the callable now");
            if (exception) {
                throw new FileNotFoundException("Error doing input and output");
            }
            return null;
        };
        List<Class<?>> retryableExceptions = new ArrayList<>();
        retryableExceptions.add(IOException.class);
        retryableExceptions.add(FileNotFoundException.class);

        int maxBackOffSeconds = 5000;
        Jitter jitter = v-> maxBackOffSeconds;

        RetryExecutor<String> exec = new RetryExecutor<String>(retries, callable, retryableExceptions, Collections.emptyList(),
                maxBackOffSeconds);
        try {
            exec.execute();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
