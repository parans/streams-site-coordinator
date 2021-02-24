package com.teradata.streams.sitecoordinator.models;

import java.util.Map;

import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.SystemType;

public class StreamModel {
	
	public class StreamSourceConfig {
		public String sourceName;
		public Map<String, String> properties;
		
		StreamSourceConfig(String sourceName, Map<String, String> properties) {
			this.sourceName = sourceName;
			this.properties = properties;
		}
	}
	
	public class TeradataConnectionConfig {
		public String systemName;
		public Map<String, String> properties;
		
		TeradataConnectionConfig(String systemName, Map<String, String> properties) {
			this.systemName = systemName;
			this.properties = properties;
		}
	}
	
	
    private String streamId;
    private StreamSourceConfig streamConfig;
    private TeradataConnectionConfig tdConnectionConfig;

    public TeradataConnectionConfig getTdConnectionConfig() {
		return tdConnectionConfig;
	}

	public void setTdConnectionConfig(TeradataConnectionConfig tdConnectionConfig) {
		this.tdConnectionConfig = tdConnectionConfig;
	}

	public String getStreamId() {
        return streamId;
    }

    public void setStreamId(String streamId) {
        this.streamId = streamId;
    }
    
    
    public StreamSourceConfig getStreamConfig() {
		return streamConfig;
	}

	public void setStreamConfig(StreamSourceConfig streamConfig) {
		this.streamConfig = streamConfig;
	}

	public static StreamModel toStreamModel(StartStreamRequestDTO ssrd) {
    	StreamModel sm = new StreamModel();
    	sm.setStreamId(ssrd.getStreamId());
    	StreamSourceConfig ssc = null;
    	if(ssrd.getSourceSystemType() == SystemType.KAFKA) {
    		ssc = sm.new StreamSourceConfig(ssrd.getKafkaConnectionConfig().getClusterName(), 
    				ssrd.getKafkaConnectionConfig().getProperties());
    	} else if(ssrd.getSourceSystemType() == SystemType.KINESIS) {
    		ssc = sm.new StreamSourceConfig(ssrd.getKinesisConnectionConfig().getKafkaStreamName(), 
    				ssrd.getKinesisConnectionConfig().getProperties());
    	}
    	sm.setStreamConfig(ssc);
    	return sm;
    }
}
