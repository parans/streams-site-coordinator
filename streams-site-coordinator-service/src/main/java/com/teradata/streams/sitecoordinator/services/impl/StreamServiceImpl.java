package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.ColumnMetadataDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TargetTableConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.IngestWorkerConsumeAction;
import com.teradata.streams.sitecoordinator.models.StreamAllocationPlan;
import com.teradata.streams.sitecoordinator.models.StreamConfig;
import com.teradata.streams.sitecoordinator.models.StreamModel;
import com.teradata.streams.sitecoordinator.services.IngestWorkerCoordinatorService;
import com.teradata.streams.sitecoordinator.services.ProvisionerService;
import com.teradata.streams.sitecoordinator.services.QueryGridManagerCoordinatorService;
import com.teradata.streams.sitecoordinator.services.SiteCoordinatorSchedulerService;
import com.teradata.streams.sitecoordinator.services.StreamService;
import com.teradata.streams.sitecoordinator.services.WorkerOrchestratorService;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;

import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.stream.Collectors;

@Service
public class StreamServiceImpl implements StreamService {
    Logger logger = LoggerFactory.getLogger(StreamServiceImpl.class);

    private  Map<String, StartStreamRequestDTO> streamConfigRepo;

    @Autowired
    private KafkaLookupService kafkaLookupService;
    
    @Autowired
    private TeradataDBService teradataDBService;
    
    @Autowired
    private SiteCoordinatorSchedulerService coreScheduler;
    
    @Autowired
    private ProvisionerService provisionerService;
    
    @Autowired
    private WorkerOrchestratorService workerOrchestratorService;
    
    @Autowired
    private IngestWorkerCoordinatorService ingestWorkerCoordinatorService;
    
    @Autowired
    private QueryGridManagerCoordinatorService qgmCoordinatorService;

    @PostConstruct
    private void init(){
        streamConfigRepo = new WeakHashMap<>();
    }
    
    @Override
    public void validateConfiguration(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException {
        validateConfig(startStreamRequestDTO);
    }

    @Override
    public void startStream(final StartStreamRequestDTO streamRequest) {
    	Runnable startStreamTask = () -> {
    		StreamModel sm = StreamModel.toStreamModel(streamRequest);
    		
    		//TODO : report status of stream to IN_PROGRESS in control plane
    		
    		//StreamAllocationPlan is the output of function
    		StreamAllocationPlan sap = provisionerService.provision(sm);
    		
    		//Orchestrator service handles the allocation of workers asynchronously 
    		workerOrchestratorService.orchestrate(sap);
    		
    		/* Offer stream with TD Connection to Query Grid coordinator service 
    		 * QGCoordinator will poll QueryGrid on a schedule
    		 */
    		qgmCoordinatorService.offer(sm);
    		
    		//Create action for each worker
    		sap.workers.forEach(workerId -> {
    			/* Allocate partitions to workers based on a strategy, get a list 
    			 * of partitions for each worker
    			 */
    			final List<String> partitionIds = sap.allocatePartitions(workerId);
    			IngestWorkerConsumeAction iwca = new IngestWorkerConsumeAction();
    			iwca.streamConfig = new StreamConfig();
    			iwca.streamConfig.setPartitionIds(partitionIds);
    			iwca.streamConfig.setSourceName(sm.getStreamConfig().sourceName);
    			iwca.streamConfig.setProperties(sm.getStreamConfig().properties);
    			ingestWorkerCoordinatorService.submitAction(iwca);
    		});
    		
    	};
    	coreScheduler.submitTask(startStreamTask);
    }

    @Override
    public void stopStream(String streamUID) {

    }

    @Override
    public List<ColumnMetadataDTO> getColumnMetadata(String streamUID) {
        if(streamConfigRepo.containsKey(streamUID)){
            StartStreamRequestDTO streamRequestDTO = streamConfigRepo.get(streamUID);
            //Assuming the Request is valid by now
            return streamRequestDTO
                    .getTargetTableConfDTO()
                    .getMappingRules()
                    .stream()
                    .map(recordFieldTranslationRuleDTO -> new ColumnMetadataDTO(){{
                        setLength(recordFieldTranslationRuleDTO.getLength());
                        setName(recordFieldTranslationRuleDTO.getTargetColumn());
                        setType(recordFieldTranslationRuleDTO.getDataTypeCode());
                        setPrecision(recordFieldTranslationRuleDTO.getPrecision());
                        setScale(recordFieldTranslationRuleDTO.getScale());
                    }})
                    .collect(Collectors.toList());
        }
        return  null;
    }

    private void validateConfig(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException {
        validateKafkaConfig(startStreamRequestDTO);
        validateDatabaseConfig(startStreamRequestDTO);
    }

    private void validateKafkaConfig(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException {
        if (!startStreamRequestDTO.getKafkaConnectionConfig().getProperties().containsKey("bootstrap.servers")) {
            throw new InvalidConfigException("kafkaConnectionConfig->properties->bootstrap.servers is a required connection property");
        }
        if (startStreamRequestDTO.getKafkaConsumerOffsets().getTopicName().isEmpty()) {
            throw new InvalidConfigException("kafkaConsumerOffsets->topicName is not specified");
        }
        Map<String, String> properties = startStreamRequestDTO.getKafkaConnectionConfig().getProperties();
        String topicName = startStreamRequestDTO.getKafkaConsumerOffsets().getTopicName();
        try {
            kafkaLookupService.getTopicPartitionCount(properties, topicName);
        } catch (InvalidConfigException e) {
            throw e;
        } catch (Exception e) {
            logger.error("Failed to verify Topic", e);
            throw new InvalidConfigException("Failed to lookup Kafka topic details", e);
        }
    }

    private void validateDatabaseConfig(StartStreamRequestDTO startStreamRequestDTO) throws InvalidConfigException {
        if (!startStreamRequestDTO.gettDConnectionConfig().getProperties().containsKey("host")) {
            throw new InvalidConfigException("tDConnectionConfig->properties->host is a required connection property");
        }
        if (!startStreamRequestDTO.gettDConnectionConfig().getProperties().containsKey("logmech")) {
            throw new InvalidConfigException("tDConnectionConfig->properties->logmech is a required connection property");
        }
        Map<String, String> properties = startStreamRequestDTO.gettDConnectionConfig().getProperties();
        TargetTableConfDTO tableConf = startStreamRequestDTO.getTargetTableConfDTO();
        try {
            teradataDBService.verifyTable(properties, tableConf);
        } catch (InvalidConfigException e) {
            throw e;
        } catch (Exception e) {
            logger.error("Failed to verify table", e);
            throw new InvalidConfigException("Failed validate Database Connection and/or Database Table", e);
        }
    }

}
