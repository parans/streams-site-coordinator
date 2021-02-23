package com.teradata.streams.sitecoordinator.dto.worker;

import java.util.List;

public class ErrorThreshold {
	public String streamId;
	public List<ErrorActionThreshold> actionThresholds;
	
	public class ErrorActionThreshold {
		public double errorThreshold;
		public SiteCoordinatorAction streamAction;
		
		public double getErrorThreshold() {
			return errorThreshold;
		}
		public void setErrorThreshold(double errorThreshold) {
			this.errorThreshold = errorThreshold;
		}
		public SiteCoordinatorAction getStreamAction() {
			return streamAction;
		}
		public void setStreamAction(SiteCoordinatorAction streamAction) {
			this.streamAction = streamAction;
		}
	}
	
	public String getStreamId() {
		return streamId;
	}
	public void setStreamId(String streamId) {
		this.streamId = streamId;
	}
	public List<ErrorActionThreshold> getActionThresholds() {
		return actionThresholds;
	}
	public void setActionThresholds(List<ErrorActionThreshold> actionThresholds) {
		this.actionThresholds = actionThresholds;
	}
	
	
}
