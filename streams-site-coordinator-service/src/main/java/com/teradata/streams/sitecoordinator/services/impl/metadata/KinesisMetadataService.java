package com.teradata.streams.sitecoordinator.services.impl.metadata;

import com.fasterxml.jackson.core.type.TypeReference;
import com.teradata.streams.api.common.external.credentials.details.KinesisCredentialDetailsDto;
import com.teradata.streams.sitecoordinator.constants.ServiceConstants;
import com.teradata.streams.sitecoordinator.dto.stream.KinesisConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.exceptions.InvalidRequestException;
import com.teradata.streams.sitecoordinator.models.KinesisStreamSourceConfig;
import com.teradata.streams.sitecoordinator.models.StreamSourceConfig;
import com.teradata.streams.sitecoordinator.services.impl.KinesisLookupService;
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
public class KinesisMetadataService implements SourceSystemMetadataService{

    private static final Logger logger = LoggerFactory.getLogger(KinesisMetadataService.class);

    @Autowired
    private KinesisLookupService kinesisLookupService;

    @Override
    public List<String> getTopics(String kinesisCredentials, Map<String, String> queryParams) throws IOException,
            InvalidConfigException {
        String region = queryParams.get(ServiceConstants.REGION);

        if(region == null) {
            String errorMessage = "region is missing";
            logger.error(errorMessage);

            throw new InvalidRequestException(errorMessage, null);
        }

        StreamSourceConfig kinesisStreamSourceConnectionConfig =
                getKinesisStreamSourceConfigWithConnectionProperties(kinesisCredentials, region);

        List<String> topics = kinesisLookupService.getTopics(kinesisStreamSourceConnectionConfig);
        logger.info("Total no of topics received : {} ", topics.size());

        return topics;
    }

    private StreamSourceConfig getKinesisStreamSourceConfigWithConnectionProperties(String kinesisCredentials,
                                                                                  String region) {
        KinesisConnectionConfigDTO kinesisConnectionConfigDTO = new KinesisConnectionConfigDTO();
        KinesisCredentialDetailsDto kinesisCredentialDetailsDto = getKinesisCredentialDetailsDto(kinesisCredentials);
        String roleArn = kinesisCredentialDetailsDto.getRoleArn();

        if (roleArn == null) {
            String errorMessage = "Role arn is missing";
            logger.error(errorMessage);

            throw new InvalidRequestException(errorMessage, null);
        }

        Map<String, String> extraConnectionProperties = new HashMap<>();
        kinesisConnectionConfigDTO.setProperties(extraConnectionProperties);
        kinesisConnectionConfigDTO.setRegion(region);
        kinesisConnectionConfigDTO.setRoleArn(roleArn);

        KinesisStreamSourceConfig kinesisStreamSourceConfig = new KinesisStreamSourceConfig();
        kinesisStreamSourceConfig.setKinesisConnectionConfigDTO(kinesisConnectionConfigDTO);

        return kinesisStreamSourceConfig;
    }

    public KinesisCredentialDetailsDto getKinesisCredentialDetailsDto(String kinesisCredentials) {
        return HeaderUtil.deserializeXAuthCredentialsHeader(kinesisCredentials,
                new TypeReference<KinesisCredentialDetailsDto>() {});
    }
}
