package com.teradata.streams.sitecoordinator;

import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;
import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.context.support.ReloadableResourceBundleMessageSource;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;

import javax.annotation.PreDestroy;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

@Configuration
public class AppConfig {
    public static final Logger logger = LoggerFactory.getLogger(AppConfig.class);
    @Bean
    public OpenAPI customOpenAPI() {
        return new OpenAPI()
                .components(new Components())
                .info(new Info()
                        .title("Streams Site Coordinator API")
                        .description(
                                "<header>Spring Boot RESTful service using springdoc-openapi and OpenAPI 3.<br/><br/>" +
                                        "Service intended for Workers, QGM Manager and API Users</header>")
                        .version("1.0.0")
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
     * Singleton single threaded Executor used for running short lived Site Coordinator tasks
     * used across Site Coordinator Services
     */
    @Bean
    public ScheduledExecutorService scheduledExecutorService(){
        return Executors.newSingleThreadScheduledExecutor();
    }

    @Autowired
    DatabaseIngestScheduler databaseIngestScheduler;

    @EventListener
    public void onApplicationReadyEvent(ApplicationReadyEvent event) {
        logger.info("startup()");
        databaseIngestScheduler.startUp();
    }
    @PreDestroy
    private void shutdown(){
        logger.info("shutdown()");
        databaseIngestScheduler.shutDown();
    }

}
