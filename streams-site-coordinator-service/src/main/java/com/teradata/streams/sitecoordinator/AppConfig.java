package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.ancillary.NoopRecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerService;
import com.teradata.streams.sitecoordinator.ancillary.RecordBatchTunerServiceImpl;
import com.teradata.streams.sitecoordinator.services.impl.KafkaLookupService;
import com.teradata.streams.sitecoordinator.services.impl.AwsWorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.impl.KubernetesWorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.impl.NoopCoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.impl.CoordinatorManagerServiceImpl;
import com.teradata.streams.sitecoordinator.services.impl.VraWorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.impl.mock.MockKafkaConsumer;
import io.fabric8.kubernetes.client.DefaultKubernetesClient;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import software.amazon.awssdk.services.ecs.EcsClient;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConnectionStateException;
import com.teradata.streams.sitecoordinator.services.CoordinatorManagerService;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import com.teradata.streams.sitecoordinator.services.StartUpHandlerService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;
import com.teradata.streams.sitecoordinator.services.utils.UUIDGenerator;
import com.teradata.streams.sitecoordinator.util.HttpUtil;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.context.event.EventListener;
import org.springframework.context.support.ReloadableResourceBundleMessageSource;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

import javax.annotation.PreDestroy;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

@Configuration
public class AppConfig {
    public static final Logger logger = LoggerFactory.getLogger(AppConfig.class);

    @Bean
    public OpenAPI customOpenAPI() {
        return new OpenAPI()
                .addSecurityItem(new SecurityRequirement().addList(ServiceConstants.BASIC_AUTH_SECURITY_SCHEME_NAME))
                .components(new Components()
                        .addSecuritySchemes(ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME,
                                new SecurityScheme()
                                        .name(ServiceConstants.BEARER_AUTH_SECURITY_SCHEME_NAME)
                                        .type(SecurityScheme.Type.HTTP)
                                        .scheme("bearer")
                                        .bearerFormat("JWT")
                        )
                        .addSecuritySchemes(ServiceConstants.BASIC_AUTH_SECURITY_SCHEME_NAME,
                                new SecurityScheme()
                                        .name(ServiceConstants.BASIC_AUTH_SECURITY_SCHEME_NAME)
                                        .type(SecurityScheme.Type.HTTP)
                                        .scheme("basic")
                        ))
                .info(new Info()
                        .title("Streams Site Coordinator API")
                        .description(
                                "<header>Spring Boot RESTful service using springdoc-openapi and OpenAPI 3.<br/><br/>" +
                                        "Service intended for Workers, QGM Manager and API Users</header>")
                );
    }
    @Bean
    public MessageSource messageSource() {
        ReloadableResourceBundleMessageSource messageSource = new ReloadableResourceBundleMessageSource();
        messageSource.setBasename("classpath:messages");
        messageSource.setDefaultEncoding("UTF-8");
        return messageSource;
    }
    @Bean
    public LocalValidatorFactoryBean validator() {
        LocalValidatorFactoryBean bean = new LocalValidatorFactoryBean();
        bean.setValidationMessageSource(messageSource());
        return bean;
    }
    
    /**
     * Conditionally initialize Orchestrator service. On a VRA setup
     *  {site-coordinator.stream.orchestrator.platform=VRA}
     *  This property will be initialized.
     * @return
     */
    @Primary
    @Bean(name = "vraWorkerOrchestratorService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.orchestrator", name = "platform", havingValue = "VRA")
    public WorkerOrchestratorService vraWorkerOrchestrator() {
        return new VraWorkerOrchestratorService();
    }

    /**
     * Conditionally initialize Orchestrator service. On an AWS setup
     *  {site-coordinator.stream.orchestrator.platform=AWS}
     *  This property will be initialized.
     * @return
     */
    @Primary
    @Bean(name = "awsWorkerOrchestratorService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.orchestrator", name = "platform", havingValue = "AWS")
    public WorkerOrchestratorService awsWorkerOrchestrator() {
        return new AwsWorkerOrchestratorService(EcsClient.create(), new UUIDGenerator());
    }

    /**
     * Conditionally initialize Orchestrator service. On a kubernetes setup
     *  {site-coordinator.stream.orchestrator.platform=K8S}
     *  This property will be initialized.
     * @return
     */
    @Primary
    @Bean(name = "kubernetesWorkerOrchestratorService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.orchestrator", name = "platform", havingValue = "K8S")
    public WorkerOrchestratorService kubernetesWorkerOrchestrator() {
        return new KubernetesWorkerOrchestratorService(new DefaultKubernetesClient());
    }
    
    /**
     * Conditionally initialize CoordinatorManager. In a dev/local setup
     * NoopCoordinatorManagerImpl will be initialized
     * {site-coordinator.managementplane.enabled=false} property is set
     * @return
     */
    @Bean(name = "noopCoordinatorManagerService")
    @ConditionalOnProperty(prefix = "site-coordinator.managementplane", name = "enabled", havingValue = "false")
    public CoordinatorManagerService noopCoordinatorManagerService() {
        return new NoopCoordinatorManagerService();
    }

    /**
     * Conditionally initialize CoordinatorManager. In a integration/production setup
     * CoordinatorManagerImpl will be initialized
     * {site-coordinator.managementplane.enabled=true} property is set
     * @return
     */
    @Bean(name = "coordinatorManagerService")
    @ConditionalOnProperty(prefix = "site-coordinator.managementplane", name = "enabled", havingValue = "true")
    public CoordinatorManagerService coordinatorManagerService() {
        return new CoordinatorManagerServiceImpl();
    }


    /**
     * Conditionally initialize RecordBatchTunerService. This is a feature flag
     * NoopRecordBathTunerServiceImpl will be initialized
     * {site-coordinator.stream.recordbatch.tuner.enabled=false} property is set
     * @return
     */
    @Bean(name = "noopRecordBatchTunerService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.recordbatch.tuner", name = "enabled", havingValue = "false")
    public RecordBatchTunerService noopRecordBatchTunerService() {
        return new NoopRecordBatchTunerServiceImpl();
    }

    /**
     * Conditionally initialize RecordBatchTunerService. This is a feature flag
     * RecordBatchTunerServiceImpl will be initialized
     * {site-coordinator.stream.recordbatch.tuner.enabled=true} property is set
     * @return
     */
    @Primary
    @Bean(name = "recordBatchTunerService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.recordbatch.tuner", name = "enabled", havingValue = "true")
    public RecordBatchTunerService recordBatchTunerService() {
        return new RecordBatchTunerServiceImpl();
    }

    /**
     * Conditionally initialize KafkaLookupService. This is a integration testing flag
     * KafkaLookupService will be initialized
     * {site-coordinator.stream.mock.kafka.enabled=false} property is set
     * @return
     */
    @Primary
    @Bean(name = "kafkaLookupService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.lookupService.kafka", name = "type", havingValue = "real")
    public KafkaLookupService kafkaLookupService() {
        return new KafkaLookupService(KafkaConsumer::new);
    }

    @Bean(name = "mockKafkaLookupService")
    @ConditionalOnProperty(prefix = "site-coordinator.stream.lookupService.kafka", name = "type", havingValue = "mock")
    public KafkaLookupService mockKafkaLookupService() {
        return new KafkaLookupService(MockKafkaConsumer::new);
    }

    /**
     * Singleton single threaded Executor used for running short lived Site Coordinator tasks
     * used across Site Coordinator Services
     */
    @Bean
    public ScheduledExecutorService scheduledExecutorService(){
        return Executors.newSingleThreadScheduledExecutor();
    }

    @Bean
    public StartUpHandlerService startUpHandlerService() {
        return new StartUpHandlerService();
    }
    
    @Bean
    public HttpClient httpClient() {
        String to = System.getenv(HttpUtil.SC_TIMEOUT_MS_ENV);
        long scTimeOutMs = Long.parseLong(to == null || to.isBlank() ? HttpUtil.SC_DEFAULT_TIMEOUT : to);
        return HttpClient.newBuilder().connectTimeout(Duration.ofMillis(scTimeOutMs)).build();
    }

    @Autowired
    private RecordBatchTunerService recordBatchTunerService;

    @Autowired
    private DatabaseIngestScheduler databaseIngestScheduler;

    @Autowired
    private StartUpHandlerService startUpHandlerService;

    @EventListener
    public void onApplicationReadyEvent(ApplicationReadyEvent event) throws InvalidConnectionStateException {
        logger.info("startup()");

        startUpHandlerService.bootstrap();

        databaseIngestScheduler.startUp();

        recordBatchTunerService.init();
    }

    @PreDestroy
    private void shutdown(){
        logger.info("shutdown()");
        databaseIngestScheduler.shutDown();
        recordBatchTunerService.shutDown();
    }

    private static Properties properties;

    public static Properties properties() {
        if(properties != null) {
            return properties;
        }
        ClassLoader loader = Thread.currentThread().getContextClassLoader();

        if (loader == null) {
            throw new IllegalStateException("Couldn't get classloader instance");
        }

        Properties properties = new Properties();
        try (InputStream resourceStream = loader.getResourceAsStream("application.properties")) {
            properties.load(resourceStream);
        } catch (IOException e) {
            e.printStackTrace();
        }
        return properties;
    }
}