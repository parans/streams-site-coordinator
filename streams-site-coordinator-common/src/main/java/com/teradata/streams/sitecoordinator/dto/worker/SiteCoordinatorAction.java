package com.teradata.streams.sitecoordinator.dto.worker;

public enum SiteCoordinatorAction {
	START_STREAM("start_stream"),
	STOP_STREAM("stop_stream"),
	ALARM("alarm"),
	NOTIFY("notify");
	
	String value;
	SiteCoordinatorAction(String val) {
		value = val;
	}
	
}
