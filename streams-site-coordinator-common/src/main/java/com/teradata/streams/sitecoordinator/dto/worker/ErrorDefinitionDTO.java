package com.teradata.streams.sitecoordinator.dto.worker;

public class ErrorDefinitionDTO {
	private String streamId;
	private String partitionId;
	private Phase phase;
	private ErrorCategory errorCategory;
	private int totalConsumed;
	private long timestamp;

	public long getTimestamp() {
		return timestamp;
	}

	public void setTimestamp(long timestamp) {
		this.timestamp = timestamp;
	}

	public String getStreamId() {
		return streamId;
	}

	public void setStreamId(String sid) {
		this.streamId = sid;
	}

	public String getPartitionId() {
		return partitionId;
	}

	public void setPartitionId(String pid) {
		this.partitionId = pid;
	}

	public Phase getPhase() {
		return phase;
	}

	public void setPhase(Phase phase) {
		this.phase = phase;
	}

	public ErrorCategory getErrorCategory() {
		return errorCategory;
	}

	public void setErrorCategory(ErrorCategory ec) {
		this.errorCategory = ec;
	}
	
	public int getTotalConsumed() {
		return totalConsumed;
	}
	
	public void setTotalConsumed(int tc) {
		this.totalConsumed = tc;
	}

	public static class ErrorDefinitionBuilder {
		String streamId;
		String parttionId;
		Phase phase;
		ErrorCategory errorCategory;

		public ErrorDefinitionBuilder streamId(String sid) {
			streamId = sid;
			return this;
		}

		public ErrorDefinitionBuilder partitionId(String pid) {
			parttionId = pid;
			return this;
		}

		public ErrorDefinitionBuilder phase(Phase phase) {
			this.phase = phase;
			return this;
		}

		public ErrorDefinitionBuilder errorCategory(ErrorCategory ec) {
			this.errorCategory = ec;
			return this;
		}

		public ErrorDefinitionDTO build() {
			ErrorDefinitionDTO ssm = new ErrorDefinitionDTO();
			ssm.streamId = this.streamId;
			ssm.partitionId = this.parttionId;
			ssm.phase = this.phase;
			ssm.errorCategory = this.errorCategory;
			return ssm;
		}
	}
}
