package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;

class StreamValidationServiceTest {

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_InvalidTable() throws IOException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();
		List<DBTableColumnMetadata> dbTableColumnMetadataList = new ArrayList<>();
		assertThrows(InvalidConfigException.class, () -> {
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					dbTableColumnMetadataList,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_valid_mapping() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));

		StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
				mockDBTableColumnInfo,
				recordFieldTranslationRuleDTOList);
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_invalid_column_type() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		// mock Event_Id column is VARCHAR but specified sqlType is INTEGER in transformation rule
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "INTEGER", 12,
				true, 12, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_missing_column_name() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		// mock Event_Id column is missing but specified in transformation rule
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_invalid_max_length() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		// mock Event_Id column length is 15 here but the maxLength in transformation rule is 16
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", 12,
				true, 12, 0, 15));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_invalid_required_flag() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList
				= startStreamRequestDTO.getTransformationRules();

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		// Mapping rule says First_name is not required but Table column is not nullable
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR",
				12, false, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

}