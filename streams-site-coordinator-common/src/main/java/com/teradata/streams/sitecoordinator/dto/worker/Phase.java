package com.teradata.streams.sitecoordinator.dto.worker;

public enum Phase {

    CONSUME("consume"),
    SHRED("shred"),
    INGEST("ingest");
    
    private String value;
    
    Phase(String val) {
	this.value = val;
    }
    
    @Override
    public String toString() {
	return this.value;
    }
}
