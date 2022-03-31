package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.dto.stream.TeradataConnectionConfDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.services.EventStreamingSystemService;
import com.teradata.streams.sitecoordinator.services.SystemMetadataService;
import com.teradata.streams.sitecoordinator.services.factories.EventStreamingSystemServiceFactory;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.core.env.Environment;
import org.springframework.test.util.ReflectionTestUtils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

@ExtendWith(MockitoExtension.class)
class StreamValidationServiceTest {

    private static Integer unicodeCharacterType = 2; 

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", unicodeCharacterType, true, 255, 0, 255, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, 4, 2, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", null, true, 6, 3, 0, 0));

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
        mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "INTEGER", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", unicodeCharacterType, true, 255, 0, 255, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, 4, 2, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", null, true, 6, 3, 0, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", unicodeCharacterType, true, 255, 0, 255, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, 4, 2, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", null, true, 6, 3, 0, 0));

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
		// mock Event_Id column length is 1 here but the maxLength in transformation rule is 16
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", unicodeCharacterType, true, 32, 0, 1, 2));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", unicodeCharacterType, true, 255, 0, 255, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, 4, 2, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", null, true, 6, 3, 0, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", unicodeCharacterType, false, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", unicodeCharacterType, true, 255, 0, 255, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", null, true, 10, 0, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", unicodeCharacterType, true, 32, 0, 32, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, 4, 2, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", null, true, 6, 3, 0, 0));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_validate_min_max_rules_against_db_capacity() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getDecimalTestStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> transformationRules = startStreamRequestDTO.getTransformationRules();

		// null precision/scale is acceptable (they are ignored now)
		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", null, true, null, null, 0, 0));

		assertDoesNotThrow(()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					transformationRules);
		});

		// define table (metadata)
		List<DBTableColumnMetadata> metadata = new ArrayList<>();
		metadata.add(new DBTableColumnMetadata("Decimal", "DECIMAL", null, true, 6, 3, 0, 0));
		metadata.add(new DBTableColumnMetadata("Dec",     "DECIMAL", null, true, 6, 3, 0, 0));
		metadata.add(new DBTableColumnMetadata("Numeric", "DECIMAL", null, true, 6, 3, 0, 0));
		metadata.add(new DBTableColumnMetadata("Number",  "NUMBER",  null, true, 6, 3, 0, 0));
		metadata.add(new DBTableColumnMetadata("Big",     "NUMBER",  null, true, null, 3, 0, 0));
		metadata.add(new DBTableColumnMetadata("Star",     "NUMBER",  null, true,-128, 3, 0, 0));

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Decimal", "DECIMAL", true, 20);
			rule.setMaxValue("9999999");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected to throw, because it can hold only 999.999 but maxValue is 999999
			assertThrows(InvalidConfigException.class, () -> {
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream", metadata, rules);
			});
		}

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Dec", "DECIMAL", true, 20);
			rule.setMinValue("-1000");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected to throw, because it can hold only -999.999 but minValue is -1000
			assertThrows(InvalidConfigException.class, () -> {
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
						metadata,
						rules);
			});
		}

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Numeric","DECIMAL",true,20);
			rule.setMaxValue("9999999");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected to throw, because it can hold only 999.999 but maxValue is 999999
			assertThrows(InvalidConfigException.class, () -> {
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream", metadata, rules);
			});
		}

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Number","NUMBER",true,20);
			rule.setMinValue("-1000");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected to throw, because it can hold only -999.999 but minValue is -1000
			assertThrows(InvalidConfigException.class, () -> {
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
						metadata,
						rules);
			});
		}

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Big","NUMBER",true,20);
			rule.setMinValue("-1000");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected not to throw, because null precision means +/- 10.pow(125) max/min values, which accomodates -1000
			assertDoesNotThrow(()->{
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
						metadata,
						rules);
			});
		}

		{
			RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("Star","NUMBER",true,20);
			rule.setMinValue("-1000");
			List<RecordFieldTranslationRuleDTO> rules = Collections.singletonList(rule);

			// expected not to throw, because null precision means +/- 10.pow(125) max/min values, which accomodates -1000
			assertDoesNotThrow(()->{
				StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
						metadata,
						rules);
			});
		}
	}
	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_precision_scale_updated() throws InvalidConfigException {

		RecordFieldTranslationRuleDTO rftrd = new RecordFieldTranslationRuleDTO("NAME","VARCHAR",true,20);
		// For NAME precision = null and Scale is null in DTO
		rftrd.setPrecision(null);
		rftrd.setScale(null);
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = Collections.singletonList(rftrd);

		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		// For FloatingPoint precision = 6 and Scale is 6 in Database table column
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NAME", "VARCHAR", unicodeCharacterType, false, 0, 0, 20, 0));

		StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
				mockDBTableColumnInfo,
				recordFieldTranslationRuleDTOList);
		assertEquals(0,rftrd.getPrecision());
		assertEquals(0,rftrd.getScale());
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_user_set_min_max_lengths() throws InvalidConfigException {
		
		// VARCHAR
		List<RecordFieldTranslationRuleDTO> rules = new ArrayList<>();

		RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO("NAME","VARCHAR",true,null);
		RecordFieldTranslationRuleDTO rule1 = new RecordFieldTranslationRuleDTO("int","INTEGER",true,null);
		RecordFieldTranslationRuleDTO rule2 = new RecordFieldTranslationRuleDTO("dec","DECIMAL",true,null);

		rules.add(rule);
		rules.add(rule1);
		rules.add(rule2);

		List<DBTableColumnMetadata> columns = new ArrayList<>();
		columns.add(new DBTableColumnMetadata("NAME", "VARCHAR", unicodeCharacterType, false, 0, 0, 20, 0));
		columns.add(new DBTableColumnMetadata("int", "INTEGER", unicodeCharacterType, true, 10, 0, 7, 0));
		columns.add(new DBTableColumnMetadata("dec", "DECIMAL", unicodeCharacterType, true, 4, 2, 9, 0));

		// test: rule with no min/max len; field is 20; expect: max:20, min:null
		StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream", columns, rules);
		assertEquals(20,rule.getMaxLength());
		assertEquals(null,rule.getMinLength());

		// no values were explicitly set - pull them to db info
		assertEquals(7,rule1.getMaxLength());
		assertEquals(9,rule2.getMaxLength());

		rules.clear();
		rule = new RecordFieldTranslationRuleDTO("NAME","VARCHAR",true,12);
		rule.setMinLength(5);
		rule.setMaxLength(10);
		rules.add(rule);

		rule1 = new RecordFieldTranslationRuleDTO("int","INTEGER",true,3);
		rule2 = new RecordFieldTranslationRuleDTO("dec","DECIMAL",true,5);
		rules.add(rule1);
		rules.add(rule2);

		// test: rule with min:5 and max:10; field is 20; expect: max:10, min:5
		StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream", columns, rules);
		// respect settings in the rules values
		assertEquals(10,rule.getMaxLength());
		assertEquals(5,rule.getMinLength());

		// values should be equal to db settings
		assertEquals(3,rule1.getMaxLength());
		assertEquals(5,rule2.getMaxLength());
	}

	@InjectMocks
	StreamValidationService streamValidationService;

	@Spy
	EventStreamingSystemServiceFactory eventStreamingSystemServiceFactory;

	@Spy
	DBConnectionPool databaseConnectionPool;

	@Mock
	SystemMetadataService systemMetadataService;

	@Mock
	Environment env;

	@Test
	void testValidateAccessToForeignServer_foreignServerExists_success() throws InvalidConfigException {
		when(systemMetadataService.getSqleTables(any(TeradataConnectionConfDTO.class), any(String.class),
				any(), any())).thenReturn(Arrays.asList("stream_server", "pravah_server"));

		ReflectionTestUtils.setField(streamValidationService, "foreignServerDatabase", "TD_SERVER_DB");
		ReflectionTestUtils.setField(streamValidationService, "foreignServerTable", "stream_server");

		assertDoesNotThrow(()->{
			StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
			Stream stream = new StreamResource(startStreamRequestDTO);
			streamValidationService.validateAccessToForeignServerTable(stream);
		});
	}

	@Test
	void testValidateAccessToForeignServer_foreignServerDoesNotExist_shouldThrowException() throws InvalidConfigException {
		when(systemMetadataService.getSqleTables(any(TeradataConnectionConfDTO.class), any(String.class),
				any(), any())).thenReturn(Arrays.asList());

		ReflectionTestUtils.setField(streamValidationService, "foreignServerDatabase", "TD_SERVER_DB");
		ReflectionTestUtils.setField(streamValidationService, "foreignServerTable", "stream_server");

		assertThrows(InvalidConfigException.class,()->{
			StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
			Stream stream = new StreamResource(startStreamRequestDTO);
			streamValidationService.validateAccessToForeignServerTable(stream);
		});
	}

	@Test
	void testValidateAccessToForeignServer_invalidForeignServerExists_shouldThrowException() throws InvalidConfigException {
		when(systemMetadataService.getSqleTables(any(TeradataConnectionConfDTO.class), any(String.class),
				any(), any())).thenReturn(Arrays.asList("streaming_server", "pravah_server"));

		ReflectionTestUtils.setField(streamValidationService, "foreignServerDatabase", "TD_SERVER_DB");
		ReflectionTestUtils.setField(streamValidationService, "foreignServerTable", "stream_server");

		assertThrows(InvalidConfigException.class,()->{
			StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
			Stream stream = new StreamResource(startStreamRequestDTO);
			streamValidationService.validateAccessToForeignServerTable(stream);
		});
	}

	@Test
	void testValidateEventStreamingSystemConfig_KafkaSystem_success() throws IOException, InvalidConfigException {
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KAFKA)).thenReturn(eventStreamingSystemService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		doNothing().when(eventStreamingSystemService).validateConfig(any());


		assertDoesNotThrow(()->{
			streamValidationService.validateEventStreamingSystemConfig(stream);
		});

		verify(eventStreamingSystemService, times(1)).validateConfig(any());
	}

	@Test
	void testValidateEventStreamingSystemConfig_KinesisSystem_success() throws IOException, InvalidConfigException {
		EventStreamingSystemService eventStreamingSystemService = mock(KinesisLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KINESIS)).thenReturn(eventStreamingSystemService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		doNothing().when(eventStreamingSystemService).validateConfig(any());


		assertDoesNotThrow(()->{
			streamValidationService.validateEventStreamingSystemConfig(stream);
		});

		verify(eventStreamingSystemService, times(1)).validateConfig(any());
	}

	@Test
	void testValidateEventStreamingSystemConfig_kinesisLookupServiceException_throwsInvalidConfigException() throws IOException,
			InvalidConfigException {
		EventStreamingSystemService eventStreamingSystemService = mock(KafkaLookupService.class);
		when(eventStreamingSystemServiceFactory.get(StartStreamRequestDTO.SystemType.KINESIS)).thenReturn(eventStreamingSystemService);

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamKinesisDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);
		doThrow(InvalidConfigException.class).when(eventStreamingSystemService).validateConfig(any());

		assertThrows(InvalidConfigException.class, () -> {
			streamValidationService.validateEventStreamingSystemConfig(stream);
		});

		verify(eventStreamingSystemService, times(1)).validateConfig(any());
	}

	@Test
	void testValidateMatchingColumnTypeCHAR() {
		String val = "CHAR";
		String columnVal = "CHAR";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));

	}

	@Test
	void testValidateMatchingColumnTypeINTEGER() {
		String val = "INTEGER";
		String columnVal = "INTEGER";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "INT";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeINT() {
		String val = "INT";
		String columnVal = "INT";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "INTEGER";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeDECIMAL() {
		String val = "DECIMAL";
		String columnVal = "DECIMAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DEC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "NUMERIC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeDEC() {
		String val = "DEC";
		String columnVal = "DEC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DECIMAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "NUMERIC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeNUMERIC() {
		String val = "NUMERIC";
		String columnVal = "NUMERIC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DECIMAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DEC";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeFLOAT() {
		String val = "FLOAT";
		String columnVal = "FLOAT";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "REAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DOUBLE PRECISION";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeREAL() {
		String val = "REAL";
		String columnVal = "REAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "FLOAT";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "DOUBLE PRECISION";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateMatchingColumnTypeDOUBLE_PRECISION() {
		String val = "DOUBLE PRECISION";
		String columnVal = "DOUBLE PRECISION";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "FLOAT";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "REAL";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));
	}

	@Test
	void testValidateColumnConfigValidatesRawBinarySuccessfully() throws Exception {
		Stream stream = MockModels.getInstance().getRawBinaryStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "BLOB", unicodeCharacterType, false, 1024, 0, 1024, 0);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "TIMESTAMP", unicodeCharacterType,false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertDoesNotThrow(() -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigThrowsExceptionWhenRawBinaryBodyColumnIsWrongType() throws Exception {
		Stream stream = MockModels.getInstance().getRawBinaryStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "SMALLINT", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "TIMESTAMP", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigThrowsExceptionWhenRawBinaryTimestampColumnIsWrongType() throws Exception {
		Stream stream = MockModels.getInstance().getRawBinaryStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "BLOB", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "VARBYTE", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_rawBinaryFormatWithInvalidDataType_shouldThrowInvalidConfigException() throws Exception {
		Stream stream = MockModels.getInstance().getRawBinaryStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "VARBYTE", unicodeCharacterType, false,
				1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "TIMESTAMP", unicodeCharacterType,
				false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_rawTextFormatWithInvalidDataType_shouldThrowInvalidConfigException() throws Exception {
		Stream stream = MockModels.getInstance().getRawTextStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "VARCHAR", unicodeCharacterType, false,
				1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", unicodeCharacterType,
				false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigValidatesRawTextSuccessfully() throws Exception {
		Stream stream = MockModels.getInstance().getRawTextStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "CLOB", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertDoesNotThrow(() -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigThrowsExceptionWhenExpectedForRawText() throws Exception {
		Stream stream = MockModels.getInstance().getRawTextStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		dbColumns.add(column);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class,
				() -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigThrowsExceptionWhenRawTextBodyColumnIsWrongType() throws Exception {
		Stream stream = MockModels.getInstance().getRawTextStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "SMALLINT", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateColumnConfigThrowsExceptionWhenRawTextTimestampColumnIsWrongType() throws Exception {
		Stream stream = MockModels.getInstance().getRawTextStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "BLOB", unicodeCharacterType, false, 1024, 0, 1024, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "VARBYTE", unicodeCharacterType,false, 1024, 0, 1024, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

	@Test
	void testValidateErrorTableColumnConfigAcceptsValidStream() throws Exception {
		Stream stream = MockModels.getInstance().getStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("RecordTimestamp", "TIMESTAMP", unicodeCharacterType, false, null, null, 10, 10);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("Contents", "BLOB", unicodeCharacterType, false, null, null, 2097088000, 2097088000);
		DBTableColumnMetadata column3 = new DBTableColumnMetadata("Topic", "VARCHAR", unicodeCharacterType, false, null, null, 255, 255);
		DBTableColumnMetadata column4 = new DBTableColumnMetadata("Partition", "VARCHAR", unicodeCharacterType, false, null, null, 128, 128);
		DBTableColumnMetadata column5 = new DBTableColumnMetadata("Offset", "VARCHAR", unicodeCharacterType, false, null, null, 128, 128);
		DBTableColumnMetadata column6 = new DBTableColumnMetadata("StreamId", "VARCHAR", unicodeCharacterType, false, null, null, 36, 36);
		DBTableColumnMetadata column7 = new DBTableColumnMetadata("ErrorType", "VARCHAR", unicodeCharacterType, false, null, null, 64, 64);
		DBTableColumnMetadata column8 = new DBTableColumnMetadata("ErrorMessage", "VARCHAR", unicodeCharacterType, false, null, null, 255, 255);

		dbColumns.addAll(List.of(column1, column2, column3, column4, column5, column6, column7, column8));

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("ERROR_RECORDS_TABLE"));

		assertDoesNotThrow(() -> validationService.validateErrorTableColumnConfig(stream));
	}

	@Test
	void testValidateErrorTableColumnIsOkWhenStreamDoesNotHaveErrorConfig() throws Exception {
		Stream stream = MockModels.getInstance().getStreamWithPlanAndNoErrorConfig();
		StreamValidationService validationService = spy(streamValidationService);
		assertDoesNotThrow(() -> validationService.validateErrorTableColumnConfig(stream));
	}

	@Test
	void testValidateErrorTableColumnThrowsInvalidConfigExceptionWhenErrorTableIsWrong() throws Exception {
		Stream stream = MockModels.getInstance().getStreamWithPlan();
		List<DBTableColumnMetadata> dbColumns = new ArrayList<>();

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("ERROR_RECORDS_TABLE"));

		assertThrows(InvalidConfigException.class,
				() -> validationService.validateErrorTableColumnConfig(stream));
	}

	@Test
	void testGetTableColumnMetadataThrowsInvalidConfigExceptionWhenSqlExceptionIsThrown() throws Exception {
		Stream stream = MockModels.getInstance().getStreamWithPlan();
		String tableName = "table";
		when(databaseConnectionPool.getFreshJDBCConnection(any(), any()))
				.thenThrow(SQLException.class);

		assertThrows(InvalidConfigException.class,
				() -> streamValidationService.getTableColumnMetadata(stream, tableName));
	}

	@Test
	void testGetTableColumnMetadataReturnsColumnMetadata() throws Exception {
		Stream stream = MockModels.getInstance().getStreamWithPlan();
		String user = "\"user1\"";
		String tableName = "\"table\"";
		String helpQuery = String.format("help table %s.%s", user, tableName);
		String primaryIndexQuery = String.format("select ColumnName from DBC.IndicesV where uniqueflag='Y' " +
				"and DatabaseName='%s' and TableName='%s'", "user1", "table");

		Connection mockConnection = mock(Connection.class);

		PreparedStatement helpStatement = mock(PreparedStatement.class);
		ResultSet helpTableResultSet = mock(ResultSet.class);

		PreparedStatement indexStatement = mock(PreparedStatement.class);
		ResultSet primaryIndexResultSet = mock(ResultSet.class);

		when(databaseConnectionPool.getFreshJDBCConnection(any(), any()))
				.thenReturn(mockConnection);
		when(mockConnection.prepareStatement(helpQuery))
				.thenReturn(helpStatement);
		when(mockConnection.prepareStatement(primaryIndexQuery))
				.thenReturn(indexStatement);
		when(helpStatement.executeQuery())
				.thenReturn(helpTableResultSet);
		when(indexStatement.executeQuery())
				.thenReturn(primaryIndexResultSet);
        when(helpTableResultSet.next())
                .thenReturn(true)
                .thenReturn(false);

        when(helpTableResultSet.getString("Column Name"))
                .thenReturn("column");
        when(helpTableResultSet.getInt("Char Type"))
				.thenReturn(2);
        when(helpTableResultSet.getString("Nullable"))
                .thenReturn("Y");

        when(helpTableResultSet.getString("Type"))
                .thenReturn("BF");

        when(helpTableResultSet.getInt("Decimal Total Digits"))
                .thenReturn(1);

        when(helpTableResultSet.getInt("Decimal Fractional Digits"))
                .thenReturn(1);
        
        when(helpTableResultSet.getInt("Max Length"))
                .thenReturn(8);

		List<DBTableColumnMetadata> columnMetadata
				= streamValidationService.getTableColumnMetadata(stream, "table");
		assertEquals(1, columnMetadata.size());
	}

}