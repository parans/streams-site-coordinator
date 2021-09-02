package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.fasterxml.jackson.core.type.TypeReference;
import com.teradata.streams.api.common.external.credentials.details.KafkaCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.models.KafkaStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.impl.KafkaLookupService;
import com.teradata.streams.sitecoordinator.util.HeaderUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class KafkaMetadataService implements SourceSystemMetadataService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaMetadataService.class);
    public static final String KAFKA_SASL_MECHANISM = "PLAIN";

    @Autowired
    private KafkaLookupService kafkaLookupService;

    @Override
    public List<String> getTopics(String kafkaCredentials, Map<String, String> queryParams)
            throws IOException, InvalidConfigException {
        String bootstrapServers = queryParams.get(ServiceConstants.BOOTSTRAP_SERVERS);
        String systemName = queryParams.get(ServiceConstants.SYSTEM_NAME);

        if(bootstrapServers == null || systemName == null) {
            String errorMessage = "bootstrap_server or system_name is missing";
            logger.error(errorMessage);

            throw new InvalidRequestException(errorMessage, null);
        }

        StreamSourceConfig kafkaStreamSourceConnectionConfig =
                getKafkaStreamSourceConfigWithConnectionProperties(kafkaCredentials, bootstrapServers, systemName);

        List<String> topics = kafkaLookupService.getTopics(kafkaStreamSourceConnectionConfig);
        logger.info("Total no of topics received : {} ", topics.size());

        return topics;
    }

    private StreamSourceConfig getKafkaStreamSourceConfigWithConnectionProperties(String kafkaCredentials,
                                                                                  String bootstrapServers,
                                                                                  String systemName) {
        KafkaConnectionConfigDTO kafkaConnectionConfigDTO = new KafkaConnectionConfigDTO();
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto = getKafkaCredentialDetailsDto(kafkaCredentials);
        String userName = kafkaCredentialDetailsDto.getUserName();
        String password = kafkaCredentialDetailsDto.getPassword();

        if (userName == null || password == null) {
            String errorMessage = "Kafka credentials are missing";
            logger.error(errorMessage);

            throw new InvalidRequestException(errorMessage, null);
        }

        Map<String, String> extraConnectionProperties = new HashMap<>();
        kafkaConnectionConfigDTO.setBootstrapServers(bootstrapServers);
        kafkaConnectionConfigDTO.setUsername(userName);
        kafkaConnectionConfigDTO.setPassword(password);
        kafkaConnectionConfigDTO.setSystemName(systemName);
        kafkaConnectionConfigDTO.setSaslMechanism(KAFKA_SASL_MECHANISM);
        kafkaConnectionConfigDTO.setExtraConnectionProperties(extraConnectionProperties);
        kafkaConnectionConfigDTO.setSecurityProtocol(KafkaConnectionConfigDTO.KafkaSecurityProtocol.SASL_SSL);

        KafkaStreamSourceConfig kafkaStreamSourceConfig = new KafkaStreamSourceConfig();
        kafkaStreamSourceConfig.setConnectionConfig(kafkaConnectionConfigDTO);

        return kafkaStreamSourceConfig;
    }

    public KafkaCredentialDetailsDto getKafkaCredentialDetailsDto(String kafkaCredentials) {
        KafkaCredentialDetailsDto kafkaCredentialDetailsDto = HeaderUtil.deserializeXAuthCredentialsHeader(kafkaCredentials,
                new TypeReference<KafkaCredentialDetailsDto>() {});
        return kafkaCredentialDetailsDto;
    }
}
