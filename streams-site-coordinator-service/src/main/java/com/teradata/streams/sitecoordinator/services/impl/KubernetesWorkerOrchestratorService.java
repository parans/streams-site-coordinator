package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.configurations.KubernetesWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.util.GCPUtil;

import io.fabric8.kubernetes.api.model.*;
import io.fabric8.kubernetes.api.model.PodSpecFluent.ContainersNested;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.KubernetesClientException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.annotation.Cacheable;

import java.util.HashMap;
import java.util.Map;

/**
 * Manages the lifecycle of the Ingest Workers using the Kubernetes API.
 */
public class KubernetesWorkerOrchestratorService implements WorkerOrchestratorService {
    
    private static final Logger logger = LoggerFactory.getLogger(KubernetesWorkerOrchestratorService.class);
    public static final String WORKER_PREFIX = "streams-worker";
    public static final String WORKER_DEPLOYMENT_NAME = "ingest-workers";
    public static final String STREAM_ID_LABEL_NAME = "streamId";

    private static final String ETC_TDQG = "etc-tdqg";
    private static final String OPT_TDQG = "opt-tdqg";
    private static final String VAR_TDQG = "var-tdqg";
    private static final String SHARED_MEMORY = "shared-memory";

    @Autowired
    private KubernetesWorkerOrchestratorConfiguration kubernetesWorkerOrchestratorConfiguration;

    private final KubernetesClient client;
    private final String namespace;

    public KubernetesWorkerOrchestratorService(KubernetesClient client) {
        this.client = client;
        this.namespace = client.getNamespace();
    }

    /**
     * Creates template for ingest worker k8s deployment definition.
     * This template holds the various env variables required by the Ingest Worker
     * @param streamId
     * @return PodTemplateSpec
     */
    public PodTemplateSpec createWorkerPodTemplateSpec(String streamId) {
        Map<String, String> label = new HashMap<>();
        label.put(STREAM_ID_LABEL_NAME, streamId);
        return new PodTemplateSpecBuilder()
                .withSpec(createWorkerPodSpec(streamId))
                .withNewMetadata()
                .withLabels(label)
                .endMetadata()
                .build();
    }

    private PodSpec createWorkerPodSpec(String streamId) {
        EnvVarSource envVarSource = new EnvVarSourceBuilder()
                .withNewFieldRef()
                // K8S specific path to retrieve pod name (including unique deployment hash + pod hash)
                // This is as the WorkerSystemId, this name is unique across pods.
                .withFieldPath("metadata.name")
                .endFieldRef()
                .build();

        ContainersNested<PodSpecBuilder> container = new PodSpecBuilder()
                .addNewContainer()
                .withName("ingest-worker")
                .withImage(ingestWorkerImageName(kubernetesWorkerOrchestratorConfiguration.getProjectId(), 
                    kubernetesWorkerOrchestratorConfiguration.getIngestWorkerTagKey()))
                // todo make constant or add to property file / match to ECS
                .withImagePullPolicy("Always");

        addEnvToContainerSpec(container, SITE_COORDINATOR_URL_ENV, kubernetesWorkerOrchestratorConfiguration.getSiteUrl());
        addEnvToContainerSpec(container, SITE_COORDINATOR_REGION_ENV, kubernetesWorkerOrchestratorConfiguration.getRegion());
        addEnvToContainerSpec(container, STREAM_ID_ENV, streamId);
        addEnvToContainerSpec(container, DEPLOYMENT_PLATFORM, "K8S");
        addEnvToContainerSpec(container, WORKER_SYNC_PERIOD_ENV, Long.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerSyncPeriod()));
        addEnvToContainerSpec(container, WORKER_BYTE_BUFFER_QUEUE_SIZE_ENV, Integer.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerByteBufferQueueSize()));
        addEnvToContainerSpec(container, WORKER_FETCH_CONFIG_RETRIES_ENV, Integer.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerFetchConfigRetries()));
        addEnvToContainerSpec(container, WORKER_FETCH_CONFIG_SYNC_INTERVAL_ENV, Long.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerFetchConfigSyncInterval()));
        addEnvToContainerSpec(container, WORKER_BUFFER_SIZING_FACTOR_ENV, Integer.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerBufferSizingFactor()));
        addEnvToContainerSpec(container, WORKER_DATADOG_ENABLED, Boolean.toString(kubernetesWorkerOrchestratorConfiguration.isWorkerDatadogEnabled()));
        addEnvToContainerSpec(container, WORKER_DATADOG_HOST, kubernetesWorkerOrchestratorConfiguration.getWorkerDatadogHost());
        addEnvToContainerSpec(container, WORKER_DATADOG_POLLING_FREQUENCY_MS, Integer.toString(kubernetesWorkerOrchestratorConfiguration.getWorkerDatadogPollingFrequencyMs()));
        addEnvToContainerSpec(container, STREAMS_CUSTOMER_ID, kubernetesWorkerOrchestratorConfiguration.getStreamsCustomerId());
        
        // envVarSource to container, this is not a string and done via a separate method
        container.addNewEnv()
            .withName(WORKER_ID_ENV)
            .withValueFrom(envVarSource)
            .endEnv();

        // Add mounts to container spec
        addMountToContainerSpec(container, ETC_TDQG);
        addMountToContainerSpec(container, OPT_TDQG);
        addMountToContainerSpec(container, VAR_TDQG);
        addMountToContainerSpec(container, SHARED_MEMORY);
        
        PodSpecBuilder builder  = container.endContainer();
        
        // todo logger

        // Add volumes to pod spec
        addVolumeToPodSpec(builder, ETC_TDQG);
        addVolumeToPodSpec(builder, OPT_TDQG);
        addVolumeToPodSpec(builder, VAR_TDQG);
        addVolumeToPodSpec(builder, SHARED_MEMORY);
            
        return builder.build();
    }

    private void addEnvToContainerSpec(ContainersNested<PodSpecBuilder>  builder, String name, String value) {
        builder.addNewEnv()
        .withName(name)
        .withValue(value)
        .endEnv();
    }

    private void addMountToContainerSpec(ContainersNested<PodSpecBuilder>  builder, String name) {
        builder.addNewVolumeMount()
        .withName(name)
        .withMountPath(kubernetesWorkerOrchestratorConfiguration.getVolumeMap().get(name))
        .endVolumeMount();
    }

    private void addVolumeToPodSpec(PodSpecBuilder builder, String name) {
        builder.addNewVolume()
        .withName(name)
        .withNewEmptyDir()
        .endEmptyDir()
        .endVolume();
    }

    /**
     * Creates definition and deploys Kubernetes deployment of Ingest Workers.
     * @param stream
     * @throws WorkerOrchestratorException
     * @throws WorkerTimedWaitException
     * @throws StreamIdempotencyException
     */
    @Override
    public void spawnWorkers(Stream stream) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
//         At the end of orchestrate step update the status of the task in the control
//         plane to CREATED
        try {
            Map<String, String> label = new HashMap<>();
            label.put(STREAM_ID_LABEL_NAME, stream.getId());

            String deploymentName = WORKER_DEPLOYMENT_NAME + "--" + stream.getId();

            LabelSelector labelSelector = new LabelSelectorBuilder()
                    .withMatchLabels(label)
                    .build();

            Deployment deployment = new DeploymentBuilder()
                    .withNewMetadata()
                    .withName(deploymentName)
                    .endMetadata()
                    .withNewSpec()
                    .withSelector(labelSelector)
                    .withReplicas(stream.getStreamAllocationPlan().numberOfWorkers())
                    .withTemplate(createWorkerPodTemplateSpec(stream.getId()))
                    .endSpec()
                    .build();

            deployment = client.apps().deployments().inNamespace(kubernetesWorkerOrchestratorConfiguration.getNamespace()).create(deployment);

            logger.info("Created deployment with name {}", deployment.getMetadata().getName());

        } catch (KubernetesClientException ex) {
            logger.error("Kubernetes error when attempting to spawn Ingest Workers: {}", ex);
        }
    }

    @Override
    public void updateWorkers(Stream stream, int targetCount) throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {

    }

    @Override
    public void destroyWorkers(Stream stream) throws WorkerOrchestratorException {
        logger.info("Deleting workers for stream = {}", stream.getId());
        client.apps().deployments().inNamespace(namespace).list().getItems().stream()
                .filter(deployment -> {
                    String deploymentName = deployment.getSpec().getTemplate()
                            .getMetadata().getLabels().get(STREAM_ID_LABEL_NAME);
                    return deploymentName.equalsIgnoreCase(stream.getId());
                })
                .forEach(deployment -> client.apps().deployments().delete(deployment));
    }

    @Override
    public void deleteAllWorkers() throws WorkerOrchestratorException {
        logger.info("Deleting all workers...");
        // Iterate over every deployment and delete it if they are worker deployments
        client.apps().deployments().inNamespace(namespace).list().getItems().stream()
                .filter(deployment -> {
                    String deploymentName = deployment.getMetadata().getName().toLowerCase();
                    return deploymentName.startsWith(WORKER_DEPLOYMENT_NAME);
                })
                .forEach(deployment -> client.apps().deployments().delete(deployment));
    }

    @Override
    public void destroyWorkerInstance(String streamId, String workerSystemId) {
        logger.info("Deleting worker={} for stream={}", workerSystemId, streamId);
        // Find the pod with this name and delete it
        client.pods().inNamespace(namespace).withName(workerSystemId).delete();
    }

    @Override
    public String getPrivateIpAddress() {
        // Current placeholder, will be implemented or removed in future
        logger.warn("No ip address is being returned in this setup, nop");
        return null;
    }

    @Cacheable(value = "ingestWorkerTag")
    private String ingestWorkerImageName(String projectId, String ingestWorkerTagKey) {
        String ingestWorkerTag = GCPUtil.getSecret(projectId, ingestWorkerTagKey);
        return kubernetesWorkerOrchestratorConfiguration.getIngestWorkerImageName().concat(":")
                .concat(ingestWorkerTag);
    }
}
