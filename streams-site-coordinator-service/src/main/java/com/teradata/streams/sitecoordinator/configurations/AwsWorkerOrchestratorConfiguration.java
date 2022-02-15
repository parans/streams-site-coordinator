package com.teradata.streams.sitecoordinator.configurations;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

@Configuration
public class AwsWorkerOrchestratorConfiguration {

    @Value("${site-coordinator.site.region:}")
    private String region;

    @Value("${site-coordinator.site.cluster:}")
    private String ecsCluster;

    @Value("${site-coordinator.site.launchType:EC2}")
    private String ecsLaunchType;

    @Value("${site-coordinator.site.worker.cpus:1024}")
    private String cpus;

    @Value("${site-coordinator.site.worker.memory:2048}")
    private String memory;

    @Value("${site-coordinator.site.worker.execution.role:workerTaskExecutionRole}")
    private String executionRoleArn;

    @Value("${site-coordinator.site.worker.task.role:workerTaskExecutionRole}")
    private String taskRoleArn;

    @Value("${site-coordinator.site.worker.image:worker-image}")
    private String ingestWorkerImageName;

    @Value("${site-coordinator.site.url:}")
    private String siteUrl;

    @Value("${site-coordinator.site.ecsTaskWaitMs:5000}")
    private long taskCreationWaitIntervalMs;

    @Value("${site-coordinator.site.ecsTaskCreationWaitCount:5}")
    private int taskCreationWaitCount;

    @Value("${site-coordinator.site.worker.container:streams-ingest-worker}")
    private String ingestWorkerContainerName;

    @Value("#{${site-coordinator.site.worker.volumemap}}")
    private Map<String, String> volumeMap;

    @Value("${site-coordinator.site.worker.javaflags:}")
    private String ingestWorkerJavaFlags;

    @Value("${site-coordinator.site.worker.capacity-provider.base:0}")
    private Integer capacityProviderBase;

    @Value("${site-coordinator.site.worker.capacity-provider.weight:1}")
    private Integer capacityProviderWeight;

    @Value("${site-coordinator.site.worker.fetch.config.retries:30}")
    private int workerFetchConfigRetries;

    @Value("${site-coordinator.site.worker.fetch.config.sync.interval:1000}")
    private long workerFetchConfigSyncInterval;

    @Value("${site-coordinator.site.worker.byte.buffer.queue.size:400}")
    private int workerByteBufferQueueSize;

    @Value("${site-coordinator.site.worker.sync.period:1000}")
    private long workerSyncPeriod;

    @Value("${site-coordinator.site.worker.buffer.sizing.factor:1}")
    private int workerBufferSizingFactor;

    @Value("${management.metrics.export.statsd.enabled:false}")
    private boolean workerDatadogEnabled;

    @Value("${site-coordinator.site.worker.datadog.pollingFrequencyMs:1000}")
    private int workerDatadogPollingFrequencyMs;

    @Value("${site-coordinator.site.worker.datadog.stepMs:1000}")
    private int workerDatadogStepMs;

    @Value("${management.metrics.export.statsd.host:172.17.0.1}")
    private String workerDatadogHost;

    @Value("${streams.customer-id:CUSTOMER-ID}")
    private String streamsCustomerId;

    @Value("${site-coordinator.site.ecs.drain.maxRetryCount:10}")
    private int ecsDrainMaxRetryCount;

    @Value("${site-coordinator.application.secret-name}")
    private String secretKey;

    @Value("${spring.profiles.active:Default}")
    private String environment;

    @Value("${site-coordinator.stream.orchestrator.platform}")
    private String provider;

    @Value("${site-coordinator.site.id:siteId}")
    private String siteId;

    public String getSecretKey() {
        return secretKey;
    }

    public String getRegion() {
        return region;
    }

    public String getEcsCluster() {
        return ecsCluster;
    }

    public String getEcsLaunchType() {
        return ecsLaunchType;
    }

    public String getCpus() {
        return cpus;
    }

    public String getMemory() {
        return memory;
    }

    public String getExecutionRoleArn() {
        return executionRoleArn;
    }

    public String getTaskRoleArn() {
        return taskRoleArn;
    }

    public String getIngestWorkerImageName() {
        return ingestWorkerImageName;
    }

    public String getSiteUrl() {
        return siteUrl;
    }

    public long getTaskCreationWaitIntervalMs() {
        return taskCreationWaitIntervalMs;
    }

    public int getTaskCreationWaitCount() {
        return taskCreationWaitCount;
    }

    public String getIngestWorkerContainerName() {
        return ingestWorkerContainerName;
    }

    public Map<String, String> getVolumeMap() {
        return volumeMap;
    }

    public String getIngestWorkerJavaFlags() {
        return ingestWorkerJavaFlags;
    }

    public Integer getCapacityProviderBase() {
        return capacityProviderBase;
    }

    public Integer getCapacityProviderWeight() {
        return capacityProviderWeight;
    }

    public int getWorkerFetchConfigRetries() {
        return workerFetchConfigRetries;
    }

    public long getWorkerFetchConfigSyncInterval() {
        return workerFetchConfigSyncInterval;
    }

    public int getWorkerByteBufferQueueSize() {
        return workerByteBufferQueueSize;
    }

    public long getWorkerSyncPeriod() {
        return workerSyncPeriod;
    }

    public int getWorkerBufferSizingFactor() {
        return workerBufferSizingFactor;
    }

    public boolean isWorkerDatadogEnabled() {
        return workerDatadogEnabled;
    }

    public int getWorkerDatadogPollingFrequencyMs() {
        return workerDatadogPollingFrequencyMs;
    }

    public int getWorkerDatadogStepMs() {
        return workerDatadogStepMs;
    }

    public String getWorkerDatadogHost() {
        return workerDatadogHost;
    }

    public String getStreamsCustomerId() {
        return streamsCustomerId;
    }

    public int getEcsDrainMaxRetryCount() {
        return ecsDrainMaxRetryCount;
    }
    
    public String getEnvironment() {
        return environment;
    }
    
    public String getProvider() {
        return provider;
    }
    
    public String getSiteId() {
        return siteId;
    }
}
