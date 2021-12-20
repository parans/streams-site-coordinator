package com.teradata.streams.sitecoordinator.configurations;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.AsyncConfigurerSupport;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * This class contains thread pool beans that are used by various services.
 */
@Configuration
public class ApplicationAsyncConfiguration extends AsyncConfigurerSupport {

    @Value("${site-coordinator.aws.worker-orchestrator.maxThreadPoolSize:20}")
    private int maxThreadPoolSize;

    /**
     * This executor bean will be used by all the methods that has @Async annotation.
     */
    @Override
    @Bean("threadPoolTaskExecutor")
    public Executor getAsyncExecutor() {

        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        // TODO: finalize these values after discussing with the team
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(6);

        return executor;
    }

    /**
     * This executor bean will be used by AWS worker orchestrator methods.
     */
    @Bean("awsWorkerOrchestratorFixedThreadPool")
    public ExecutorService getAwsWorkerOrchestratorFixedThreadPool() {

        return  Executors.newFixedThreadPool(maxThreadPoolSize);
    }

}
