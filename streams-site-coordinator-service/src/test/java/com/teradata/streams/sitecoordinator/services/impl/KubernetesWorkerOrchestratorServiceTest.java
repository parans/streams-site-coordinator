package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.configurations.KubernetesWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.util.GCPUtil;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.PodList;
import io.fabric8.kubernetes.api.model.PodListBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.api.model.apps.DeploymentList;
import io.fabric8.kubernetes.api.model.apps.DeploymentListBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.mockito.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.HttpURLConnection;
import java.util.List;
import java.util.Map;
import java.io.InputStream;

import static com.teradata.streams.sitecoordinator.services.impl.KubernetesWorkerOrchestratorService.WORKER_DEPLOYMENT_NAME;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.*;

import static com.teradata.streams.sitecoordinator.services.impl.KubernetesWorkerOrchestratorService.WORKER_PREFIX;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@EnableKubernetesMockClient
@TestPropertySource(properties = {
        "site-coordinator.site.bootstrap.enabled=false"
})
class KubernetesWorkerOrchestratorServiceTest {

    private Stream stream;
    private String streamId = "stream12345";
    private StreamAllocationPlan streamAllocationPlan = mock(StreamAllocationPlan.class);

    private static KubernetesServer kubernetesServer = new KubernetesServer(false, false);
    private static KubernetesClient kubernetesClient;

    private static MockedStatic<GCPUtil> mockUtil;

    // Static initializer to init the server before retrieving the client
    static {
        kubernetesServer.before();
        kubernetesClient = kubernetesServer.getClient();
    }

    private static final String POST_DEPLOYMENTS_PATH
            = "/apis/apps/v1/namespaces/test/deployments";
    private static final String DELETE_DEPLOYMENTS_PATH
            = "/apis/apps/v1/namespaces/test/deployments/%s";
    private static final String GET_DEPLOYMENTS_PATH
            = "/apis/apps/v1/namespaces/test/deployments";
    private static final String GET_PODS_PATH
            = "/api/v1/namespaces/test/pods";

    @Autowired
    private KubernetesWorkerOrchestratorConfiguration orchestratorConfiguration;

    private KubernetesWorkerOrchestratorService orchestratorService;

    @BeforeEach
    public void setUp() {
        kubernetesServer.before();
        kubernetesClient = kubernetesServer.getClient();

        orchestratorService = new KubernetesWorkerOrchestratorService(kubernetesClient);

        ReflectionTestUtils.setField(orchestratorService, "kubernetesWorkerOrchestratorConfiguration", orchestratorConfiguration);

        streamAllocationPlan = Mockito.mock(StreamAllocationPlan.class);
        when(streamAllocationPlan.numberOfWorkers())
                .thenReturn(1);

        stream = Mockito.mock(Stream.class);
        String streamId = "streamId";
        when(stream.getId())
                .thenReturn(streamId);
        when(stream.getStreamAllocationPlan())
                .thenReturn(streamAllocationPlan);

        mockUtil = Mockito.mockStatic(GCPUtil.class);
    }

    @AfterEach
    public void teardown() {
        //  To create a new mock, the existing static mock registration must be deregistered.
        mockUtil.close();
    }

    @Test
    void testSpawnWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
                                
        mockUtil.when(() -> GCPUtil.getSecret(any(), any())).thenReturn("ingest-worker-tag");

        DeploymentBuilder deploymentBuilder = new DeploymentBuilder()
                .withNewMetadata()
                .withName(WORKER_PREFIX)
                .withLabels(Map.of("streamId", stream.getId()))
                .endMetadata();

        kubernetesServer.expect().post().withPath("/apis/apps/v1/namespaces/test/deployments")
                .andReturn(HttpURLConnection.HTTP_CREATED, deploymentBuilder.build())
                .once();

        orchestratorService.spawnWorkers(stream);
    }

    @Test
    void testDeleteAllWorkers() throws WorkerTimedWaitException, WorkerOrchestratorException {
        DeploymentBuilder deploymentBuilder1 = new DeploymentBuilder()
                .withNewMetadata()
                .withName(WORKER_DEPLOYMENT_NAME)
                .withLabels(Map.of("streamId", "stream1"))
                .endMetadata();
        DeploymentList expectedDeploymentList = new DeploymentListBuilder()
                .withItems(List.of(deploymentBuilder1.build()))
                .build();

        kubernetesServer.expect().get().withPath(GET_DEPLOYMENTS_PATH)
                .andReturn(HttpURLConnection.HTTP_OK, expectedDeploymentList)
                .once();
        kubernetesServer.expect().delete().withPath(String.format(DELETE_DEPLOYMENTS_PATH, WORKER_DEPLOYMENT_NAME))
                .andReturn(HttpURLConnection.HTTP_OK, deploymentBuilder1.build())
                .once();

        orchestratorService.deleteAllWorkers();
    }

    @Test
    void testDestroyWorkers() throws WorkerTimedWaitException, WorkerOrchestratorException {
        // 1) Initialize a deployment
        when(stream.getId())
                .thenReturn(streamId);
        DeploymentBuilder deploymentBuilder = new DeploymentBuilder()
                .withNewMetadata()
                .withName(WORKER_DEPLOYMENT_NAME)
                .endMetadata()
                .withNewSpec()
                .withNewTemplate()
                .withNewMetadata()
                .withLabels(Map.of("streamId", stream.getId()))
                .endMetadata()
                .endTemplate()
                .endSpec();

        DeploymentList expectedDeploymentList = new DeploymentListBuilder()
                .withItems(deploymentBuilder.build())
                .build();

        // 2) Set up the server to return the deployment when the client queries for the list of deployments
        // and to send HTTP_OK when the server requests to delete the deployment
        kubernetesServer.expect().get().withPath(GET_DEPLOYMENTS_PATH)
                .andReturn(HttpURLConnection.HTTP_OK, expectedDeploymentList)
                .once();
        kubernetesServer.expect().delete().withPath(String.format(DELETE_DEPLOYMENTS_PATH, WORKER_DEPLOYMENT_NAME))
                .andReturn(HttpURLConnection.HTTP_OK, deploymentBuilder.build())
                .once();

        // 3) Delete the deployment with the orchestrator service. The kubernetes client will send a delete request
        // to the server and if it matches the expected one above then no error will get thrown. 
        orchestratorService.destroyWorkers(stream);
    }

    @Test
    void testDestroyWorkerInstance() {
        PodBuilder podBuilder = new PodBuilder()
                .withNewMetadata()
                .withName("worker-1")
                .withLabels(Map.of("streamId", "stream123"))
                .endMetadata();
        PodList expectedPodList = new PodListBuilder()
                .withItems(podBuilder.build())
                .build();

        kubernetesServer.expect().get().withPath(GET_PODS_PATH)
                .andReturn(HttpURLConnection.HTTP_OK, expectedPodList)
                .once();

        orchestratorService.destroyWorkerInstance("stream123", "worker-1");
    }

    @Test
    void testGetPrivateIpAddress() {
        assertNull(orchestratorService.getPrivateIpAddress());
    }

}
