package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.ApplicationLauncher;
import com.teradata.streams.sitecoordinator.configurations.KubernetesWorkerOrchestratorConfiguration;
import com.teradata.streams.sitecoordinator.exceptions.StreamIdempotencyException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerOrchestratorException;
import com.teradata.streams.sitecoordinator.exceptions.WorkerTimedWaitException;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.services.utils.IdGenerator;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClient;
import io.fabric8.kubernetes.client.server.mock.EnableKubernetesMockClient;
import io.fabric8.kubernetes.client.server.mock.KubernetesServer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.util.ReflectionTestUtils;

import java.net.HttpURLConnection;
import java.util.Map;

import static org.mockito.Mockito.*;

import static com.teradata.streams.sitecoordinator.services.impl.KubernetesWorkerOrchestratorService.WORKER_PREFIX;

@ActiveProfiles("test")
@SpringBootTest(classes = ApplicationLauncher.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
@EnableKubernetesMockClient
class KubernetesWorkerOrchestratorServiceTest {

    private Stream stream = mock(Stream.class);

    private StreamAllocationPlan streamAllocationPlan = mock(StreamAllocationPlan.class);

    private static KubernetesServer kubernetesServer = new KubernetesServer(false, false);
    private static KubernetesClient kubernetesClient;

    // Static initializer to init the server before retrieving the client
    static {
        kubernetesServer.before();
        kubernetesClient = kubernetesServer.getClient();
    }

    public static IdGenerator idGenerator = mock(IdGenerator.class);

    private static final String POST_DEPLOYMENTS_PATH
            = "/apis/apps/v1/namespaces/test/deployments";
    private static final String DELETE_DEPLOYMENTS_PATH
            = "/apis/apps/v1/namespaces/test/deployments/%s";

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
    }

    @Test
    public void testSpawnWorkers() throws WorkerOrchestratorException, WorkerTimedWaitException, StreamIdempotencyException {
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
}
