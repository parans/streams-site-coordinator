package com.teradata.streams.sitecoordinator;
import com.teradata.streams.sitecoordinator.services.DatabaseIngestScheduler;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.MessageSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.PropertySourcesPlaceholderConfigurer;
import org.springframework.context.support.ReloadableResourceBundleMessageSource;
import org.springframework.validation.beanvalidation.LocalValidatorFactoryBean;
@Configuration
public class AppConfig implements ApplicationRunner {
    public static Logger logger = LoggerFactory.getLogger(AppConfig.class);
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
    
    @Bean
    public static PropertySourcesPlaceholderConfigurer propertySourcesPlaceholderConfigurer() {
        return new PropertySourcesPlaceholderConfigurer();
    }
    
    @Autowired
    DatabaseIngestScheduler databaseIngestScheduler;
    
    @Override
    public void run(ApplicationArguments args) throws Exception {
        logger.info("startup()");
        databaseIngestScheduler.startUp();
    }
    // TODO Add shutdown hook to call shutdown
}