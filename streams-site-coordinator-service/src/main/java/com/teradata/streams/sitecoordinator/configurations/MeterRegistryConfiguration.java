package com.teradata.streams.sitecoordinator.configurations;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.actuate.autoconfigure.metrics.MeterRegistryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.ArrayList;
import java.util.List;

@Configuration
public class MeterRegistryConfiguration {

    @Value("${spring.profiles.active:Default}")
    private String activeProfile;

    @Value("${spring.application.name}")
    private String appName;

    @Value("${datadog.tag.role}")
    private String role;

    @Value("${datadog.tag.owner}")
    private String owner;

    @Value("${datadog.tag.product_id}")
    private String product_id;

    @Value("${datadog.tag.cust_id}")
    private String cust_id;

    @Value("${site-coordinator.stream.orchestrator.platform}")
    private String platform;
    
    @Value("${site-coordinator.site.id:siteId}")
    private String siteId;

    @Bean
    MeterRegistryCustomizer<MeterRegistry> metricsCommonTags() {
        List<Tag> tags = new ArrayList<>();
        // Tags which are recommented to use:
        tags.add(Tag.of("role", role));
        tags.add(Tag.of("provider", platform));
        tags.add(Tag.of("owner", owner));
        tags.add(Tag.of("cust_id", cust_id));
        tags.add(Tag.of("product_id", product_id));
        tags.add(Tag.of("env", activeProfile));
        tags.add(Tag.of("site_id", siteId));

        tags.add(Tag.of("service", appName));
        return registry -> registry.config().commonTags(tags);
    }
}
