package com.teradata.streams.sitecoordinator.models;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ErrorRecordsConfigTest {

	@Test
	void testGetTransformationRules() {
		ErrorRecordsConfig errorRecordsConfig = new ErrorRecordsConfig();
		List<RecordFieldTranslationRuleDTO> list =
				errorRecordsConfig.getTransformationRules();
		assertNotNull(list);
	}
}