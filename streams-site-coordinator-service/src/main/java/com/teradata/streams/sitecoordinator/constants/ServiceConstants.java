package com.teradata.streams.sitecoordinator.constants;

public class ServiceConstants {
    public static final String APPLICATION_JSON = "application/json";
    public static final String BEARER_AUTH_SECURITY_SCHEME_NAME = "bearerAuth";
    public static final String BASIC_AUTH_SECURITY_SCHEME_NAME = "basicAuth";
    public static final String BOOTSTRAP_SERVERS = "bootstrap_servers";
    public static final String SYSTEM_NAME = "system_name";
    public static final String TYPE = "type";
    public static final String REGION = "region";

    // bean name suffixes

    /**
     * List of constants that define the bean name suffixes which can be used in conjunction with the system type to
     * get corresponding beans using Spring beanFactory's getBean method.
     */
    public static final String SYSTEM_LOOKUP_SERVICE_BEAN_NAME_SUFFIX = "-lookup-service";


    private ServiceConstants() {
    }
}
