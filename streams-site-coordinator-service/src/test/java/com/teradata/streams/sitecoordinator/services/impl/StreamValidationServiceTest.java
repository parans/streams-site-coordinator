package com.teradata.streams.sitecoordinator.services.impl;

import com.teradata.streams.sitecoordinator.dto.stream.KafkaConnectionConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO;
import com.teradata.streams.sitecoordinator.dto.stream.RecordFieldTranslationRuleDTO;
import com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO;
import com.teradata.streams.sitecoordinator.exceptions.InvalidConfigException;
import com.teradata.streams.sitecoordinator.models.DBTableColumnMetadata;
import com.teradata.streams.sitecoordinator.models.Stream;
import com.teradata.streams.sitecoordinator.models.StreamResource;
import com.teradata.streams.sitecoordinator.services.DBConnectionPool;
import com.teradata.streams.sitecoordinator.utils.MockModels;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

@ExtendWith(MockitoExtension.class)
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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 4, 2, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", 3, true, 6, 3, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 4, 2, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", 3, true, 6, 3, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 4, 2, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", 3, true, 6, 3, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Event_Id", "VARCHAR", 12,
				true, 12, 0, 1));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Venue_Id", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("First_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Last_Name", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Comments", "VARCHAR", 12, true, 255, 0, 255));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Seat", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Gate", "INTEGER", 4, true, 10, 0, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("Section", "VARCHAR", 12, true, 32, 0, 32));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 4, 2, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", 3, true, 6, 3, 0));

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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 4, 2, 0));
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NullPrecisionScale", "DECIMAL", 3, true, 6, 3, 0));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_invalid_precision_and_scale() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getDecimalTestStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = startStreamRequestDTO.getTransformationRules();

		// null precision from tableColumn
		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, null, 3, 0));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});

		// null scale from tableColumn
		List<DBTableColumnMetadata> mockDBTableColumnInfo2 = new ArrayList<>();
		mockDBTableColumnInfo2.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 6, null, 0));

		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo2,
					recordFieldTranslationRuleDTOList);
		});

		// precision < scale
		List<DBTableColumnMetadata> mockDBTableColumnInfo3 = new ArrayList<>();
		mockDBTableColumnInfo3.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 3, 6, 0));


		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo3,
					recordFieldTranslationRuleDTOList);
		});
	}

	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_scale_greater_than_precision() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getDecimalTestStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = startStreamRequestDTO.getTransformationRules();

		// precision < scale
		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 1, 10, 0));

		
		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
	}


	@Test
	void testValidateTranslationRulesAgainstTableColumnInfo_colscale_greater_than_tablescale() throws IOException,
			InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getInvalidDecimalTestStartStreamDTO();
		List<RecordFieldTranslationRuleDTO> recordFieldTranslationRuleDTOList = startStreamRequestDTO.getTransformationRules();

		// precision < scale
		List<DBTableColumnMetadata> mockDBTableColumnInfo = new ArrayList<>();
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("FloatingPoint", "DECIMAL", 3, true, 1, 1, 0));

		
		assertThrows(InvalidConfigException.class,()->{
			StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
					mockDBTableColumnInfo,
					recordFieldTranslationRuleDTOList);
		});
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
		mockDBTableColumnInfo.add(new DBTableColumnMetadata("NAME", "VARCHAR", 12, false, 0, 0, 20));

		StreamValidationService.validateTranslationRulesAgainstTableColumnInfo("demostream",
				mockDBTableColumnInfo,
				recordFieldTranslationRuleDTOList);
		assertEquals(0,rftrd.getPrecision());
		assertEquals(0,rftrd.getScale());
	}

	@InjectMocks
	StreamValidationService streamValidationService;
	@Spy
	KafkaLookupService kafkaLookupService;
	@Spy
	DBConnectionPool databaseConnectionPool;

	@Test
	void testValidateSourceConfig() throws IOException, InvalidConfigException {

		doReturn(1).when(kafkaLookupService).getTopicPartitionCount(any(KafkaConnectionConfigDTO.class),any(String.class));
		doNothing().when(kafkaLookupService).updateOffsets(any(KafkaConnectionConfigDTO.class),any(KafkaConsumerConfigDTO.class));

		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Stream stream = new StreamResource(startStreamRequestDTO);

		assertDoesNotThrow(()->{
			streamValidationService.validateSourceConfig(stream);
		});
	}

	@Test
	void testValidateKafkaConfigurationProperties() throws IOException, InvalidConfigException {
		StartStreamRequestDTO startStreamRequestDTO = MockModels.getInstance().getValidStartStreamDTO();
		Properties properties = kafkaLookupService.getConnectionProperties(startStreamRequestDTO.getKafkaConnectionConfig());
		assertNotNull(properties.get("key.deserializer"));
	}

	@Test
	void testValidateMatchingColumnTypeCHAR() {
		String val = "CHAR";
		String columnVal = "CHAR";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "CHARACTER";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "invalid";
		assertFalse(StreamValidationService.validateMatchingColumnType(val, columnVal));

	}

	@Test
	void testValidateMatchingColumnTypeCHARACTER() {
		String val = "CHARACTER";
		String columnVal = "CHARACTER";

		assertTrue(StreamValidationService.validateMatchingColumnType(val, columnVal));

		columnVal = "CHAR";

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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "BLOB", 0, 
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "TIMESTAMP", 0, 
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "SMALLINT", 0,
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "TIMESTAMP", 0,
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("binary_body", "BLOB", 0,
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("binary_timestamp", "VARBYTE", 0,
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "CLOB", 0,
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", 0,
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", 0,
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "SMALLINT", 0,
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "TIMESTAMP", 0,
				false, 1024, 0, 1024);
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
		DBTableColumnMetadata column1 = new DBTableColumnMetadata("text_body", "BLOB", 0,
				false, 1024, 0, 1024);
		DBTableColumnMetadata column2 = new DBTableColumnMetadata("text_timestamp", "VARBYTE", 0,
				false, 1024, 0, 1024);
		dbColumns.add(column1);
		dbColumns.add(column2);

		StreamValidationService validationService = spy(streamValidationService);
		doReturn(dbColumns).when(validationService)
				.getTableColumnMetadata(any(), eq("EVENTS_TABLE"));

		assertThrows(InvalidConfigException.class, () -> validationService.validateColumnConfig(stream));
	}

}