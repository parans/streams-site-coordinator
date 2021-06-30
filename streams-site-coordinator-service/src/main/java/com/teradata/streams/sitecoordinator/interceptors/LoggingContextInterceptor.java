package com.teradata.streams.sitecoordinator.interceptors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.web.servlet.HandlerInterceptor;
import org.springframework.web.servlet.HandlerMapping;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.util.Map;
import java.util.UUID;

public class LoggingContextInterceptor implements HandlerInterceptor {

    private final Logger log = LoggerFactory.getLogger(LoggingContextInterceptor.class);

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
            throws Exception {
        log.trace("Setting correlationId in MDC");
        addCorrelationIdInMdc(request);
        log.trace("Setting resourceId(s) in MDC");
        addResourceIdsInMdc(request);
        return true;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex)
            throws Exception {
        MDC.clear();
    }

    private void addCorrelationIdInMdc(HttpServletRequest request) {
        final String CORRELATION_ID_HEADER = "X-Correlation-Id";

        String correlationId = request.getHeader(CORRELATION_ID_HEADER);
        if(correlationId == null) {
            log.trace("Could not find correlationId in the request header. Generating random correlation id.");
            correlationId = UUID.randomUUID().toString();
        }

        MDC.put("correlationId", correlationId);

    }

    private void addResourceIdsInMdc(HttpServletRequest request) {

        final String STREAM_ID_REQ_PARAM_KEY = "streamId";
        final String WORKER_ID_REQ_PARAM_KEY = "workerId";
        final String TASK_ID_REQ_PARAM_KEY = "taskId";

        Map pathParams = (Map) request.getAttribute(HandlerMapping.URI_TEMPLATE_VARIABLES_ATTRIBUTE);
        if (pathParams != null) { // Path params will be null for GET and some of the POST requests
            if (pathParams.containsKey(STREAM_ID_REQ_PARAM_KEY)) {
                String streamId = pathParams.get(STREAM_ID_REQ_PARAM_KEY).toString();
                log.trace("Found streamId: {} in the request path params", streamId);
                MDC.put(STREAM_ID_REQ_PARAM_KEY, streamId);
            }

            if (pathParams.containsKey(WORKER_ID_REQ_PARAM_KEY)) {
                String workerId = pathParams.get(WORKER_ID_REQ_PARAM_KEY).toString();
                log.trace("Found workerId: {} in the request path params", workerId);
                MDC.put(WORKER_ID_REQ_PARAM_KEY, workerId);
            }

            if (pathParams.containsKey(TASK_ID_REQ_PARAM_KEY)) {
                String taskId = pathParams.get(TASK_ID_REQ_PARAM_KEY).toString();
                log.trace("Found taskId: {} in the request path params", taskId);
                MDC.put(TASK_ID_REQ_PARAM_KEY, taskId);
            }
        }
    }
}
