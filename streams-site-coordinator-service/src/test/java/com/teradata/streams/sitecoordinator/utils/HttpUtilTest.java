package com.teradata.streams.sitecoordinator.utils;

import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.net.ConnectException;

import com.teradata.streams.sitecoordinator.util.HttpUtil;

import org.junit.jupiter.api.Test;

public class HttpUtilTest {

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


}
