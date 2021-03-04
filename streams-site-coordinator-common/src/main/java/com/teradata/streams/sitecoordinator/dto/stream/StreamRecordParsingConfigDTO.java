package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;


@Schema(
        name = "StreamRecordParsingConfig",
        description = "Configuration to help the Parser convert a record byte array to a list of RecordFields")

public class StreamRecordParsingConfigDTO {
    public enum DataFormat {
        CSV,
        JSON,
        RAW_TEXT,
        RAW_BINARY
    }

    @NotNull(message = "StreamRecordParsingConfig->dataFormat should not be null")
    @Schema(name = "dataFormat",
            example = "JSON",
            description = "The data format in which record fields are encoded into the record byte array")
    private DataFormat dataFormat;

    @Schema(name = "characterEncoding",
            example = "UTF-8",
            defaultValue = "UTF-8",
            description = "The character encoding for the text based formats")
    private String characterEncoding;

    @Schema(name = "csvDelimiter",
            example = ",",
            defaultValue = ",",
            description = "CSV delimiter e.g \t for TAB, , for COMMA")
    private String csvDelimiter;

    @Schema(name = "csvEscapeCharacter",
            example = "\"",
			defaultValue = "\"",
            description = "CSV escape character")
    private String csvEscapeCharacter;

    @Schema(name = "csvQuoteCharacter",
            example = "|",
            description = "CSV quote character")
    private String csvQuoteCharacter;

	@Schema(name = "rawBinaryBodyColumnName",
			example = "E_BODY",
			description = "The column name in target table to populate with the record body")
	private String rawBinaryBodyColumnName;

	@Schema(name = "rawBinaryTimestampColumnName",
			example = "E_TIME",
			description = "The column name in target table to populate with record timestamp")
	private String rawBinaryTimestampColumnName;

	@Schema(name = "rawTextBodyColumnName",
			example = "E_BODY",
			description = "The column name in target table to populate with the record body")
	private String rawTextBodyColumnName;

	@Schema(name = "rawTextTimestampColumnName",
			example = "E_TIME",
			description = "The column name in target table to populate with record timestamp")
	private String rawTextTimestampColumnName;

	public DataFormat getDataFormat() {
		return dataFormat;
	}

	public void setDataFormat(DataFormat dataFormat) {
		this.dataFormat = dataFormat;
	}

	public String getCharacterEncoding() {
		return characterEncoding;
	}

	public void setCharacterEncoding(String characterEncoding) {
		this.characterEncoding = characterEncoding;
	}

	public String getCsvDelimiter() {
		return csvDelimiter;
	}

	public void setCsvDelimiter(String csvDelimiter) {
		this.csvDelimiter = csvDelimiter;
	}

	public String getCsvEscapeCharacter() {
		return csvEscapeCharacter;
	}

	public void setCsvEscapeCharacter(String csvEscapeCharacter) {
		this.csvEscapeCharacter = csvEscapeCharacter;
	}

	public String getCsvQuoteCharacter() {
		return csvQuoteCharacter;
	}

	public void setCsvQuoteCharacter(String csvQuoteCharacter) {
		this.csvQuoteCharacter = csvQuoteCharacter;
	}

	public String getRawBinaryBodyColumnName() {
		return rawBinaryBodyColumnName;
	}

	public void setRawBinaryBodyColumnName(String rawBinaryBodyColumnName) {
		this.rawBinaryBodyColumnName = rawBinaryBodyColumnName;
	}

	public String getRawBinaryTimestampColumnName() {
		return rawBinaryTimestampColumnName;
	}

	public void setRawBinaryTimestampColumnName(String rawBinaryTimestampColumnName) {
		this.rawBinaryTimestampColumnName = rawBinaryTimestampColumnName;
	}

	public String getRawTextBodyColumnName() {
		return rawTextBodyColumnName;
	}

	public void setRawTextBodyColumnName(String rawTextBodyColumnName) {
		this.rawTextBodyColumnName = rawTextBodyColumnName;
	}

	public String getRawTextTimestampColumnName() {
		return rawTextTimestampColumnName;
	}

	public void setRawTextTimestampColumnName(String rawTextTimestampColumnName) {
		this.rawTextTimestampColumnName = rawTextTimestampColumnName;
	}

	@Override
	public String toString() {
		return "StreamRecordParsingConfigDTO{" +
				"dataFormat=" + dataFormat +
				", characterEncoding='" + characterEncoding + '\'' +
				", csvDelimiter='" + csvDelimiter + '\'' +
				", csvEscapeCharacter='" + csvEscapeCharacter + '\'' +
				", csvQuoteCharacter='" + csvQuoteCharacter + '\'' +
				", rawBinaryBodyColumnName='" + rawBinaryBodyColumnName + '\'' +
				", rawBinaryTimestampColumnName='" + rawBinaryTimestampColumnName + '\'' +
				", rawTextBodyColumnName='" + rawTextBodyColumnName + '\'' +
				", rawTextTimestampColumnName='" + rawTextTimestampColumnName + '\'' +
				'}';
	}
}
