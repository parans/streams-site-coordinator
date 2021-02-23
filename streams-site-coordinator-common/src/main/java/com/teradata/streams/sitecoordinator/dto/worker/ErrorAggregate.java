package com.teradata.streams.sitecoordinator.dto.worker;

import java.util.List;

public class ErrorAggregate {
	
	public class ErrorClassification {
		public ErrorCategory errorCategory;
		public double errorRate;
		
		public ErrorClassification() {	
		}
		
		public ErrorClassification(ErrorCategory errorCategory, double errorRate) {
			this.errorCategory = errorCategory;
			this.errorRate = errorRate;
		}
	}
	
	public String streamId;
	//public String errorType;
	public long startTime;
	public long endTime;
	public int totalErrors;
	public int totalConsumed;
	public double errorRate;
	public List<ErrorClassification> errorClassification;
	
	
	public long getStartTime() {
		return startTime;
	}

	public void setStartTime(long startTime) {
		this.startTime = startTime;
	}

	public long getEndTime() {
		return endTime;
	}

	public void setEndTime(long endTime) {
		this.endTime = endTime;
	}

	public double getErrorRate() {
		return errorRate;
	}

	public void setErrorRate(double errorRate) {
		this.errorRate = errorRate;
	}

	public List<ErrorClassification> getErrorClassification() {
		return errorClassification;
	}

	public void setErrorClassification(List<ErrorClassification> errorClassification) {
		this.errorClassification = errorClassification;
	}

	public String getStreamId() {
		return streamId;
	}

	public void setStreamId(String streamId) {
		this.streamId = streamId;
	}
	
	public int getTotalErrors() {
		return totalErrors;
	}
	
	public void setTotalErrors(int err) {
		this.totalErrors = err;
	}
	
	public int getTotalConsumed() {
		return totalConsumed;
	}

	public void setTotalConsumed(int tc) {
		this.totalConsumed = tc;
	}
	
	/*public String getErrorType() {
		return errorType;
	}

	public void setErrorType(String errorType) {
		this.errorType = errorType;
	}*/
}
