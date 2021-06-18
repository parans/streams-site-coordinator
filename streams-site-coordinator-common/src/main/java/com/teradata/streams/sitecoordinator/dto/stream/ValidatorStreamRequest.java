package com.teradata.streams.sitecoordinator.dto.stream;

import com.teradata.streams.sitecoordinator.dto.stream.StreamRecordParsingConfigDTO.DataFormat;
import javax.validation.ConstraintValidator;
import javax.validation.ConstraintValidatorContext;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

public class ValidatorStreamRequest implements ConstraintValidator<ValidStreamRequest, Object> {
    @Override
    public boolean isValid(Object o, ConstraintValidatorContext constraintValidatorContext) {
        StartStreamRequestDTO startStreamRequestDTO = (StartStreamRequestDTO) o;
        constraintValidatorContext.disableDefaultConstraintViolation();
        final AtomicBoolean validationResult = new AtomicBoolean(true);

        if (startStreamRequestDTO == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO");
            return false;
        }

        if (startStreamRequestDTO.getStreamId() == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.streamId");
            return false;
        }

        if (startStreamRequestDTO.getTeradataConnectionConf() == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.teradataConnectionConfig");
            return false;
        }
        // Parsing config is available
        if (startStreamRequestDTO.getStreamRecordParsingConfig() == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.streamRecordParsingConfig");
            return false;
        }
        
        // CSV
        if (startStreamRequestDTO.getStreamRecordParsingConfig().getDataFormat()
                == StreamRecordParsingConfigDTO.DataFormat.CSV) {
            startStreamRequestDTO.getTransformationRules().forEach(recordFieldTranslationRuleDTO -> {
                if (recordFieldTranslationRuleDTO.getPropertyIndex() == null
                        || recordFieldTranslationRuleDTO.getPropertyIndex() == -1) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.transformationRules.propertyIndex");
                    validationResult.set(false);
                }
            });
        }

        // JSON
        if (startStreamRequestDTO.getStreamRecordParsingConfig().getDataFormat()
                == StreamRecordParsingConfigDTO.DataFormat.JSON) {
            startStreamRequestDTO.getTransformationRules().forEach(recordFieldTranslationRuleDTO -> {
                if (recordFieldTranslationRuleDTO.getPropertyPath() == null
                        || recordFieldTranslationRuleDTO.getPropertyPath().isBlank()) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.transformationRules.propertyPath");
                    validationResult.set(false);
                }
            });
        }
        
        // Check Transformation rules if JSON or CSV
        StreamRecordParsingConfigDTO.DataFormat format = startStreamRequestDTO.getStreamRecordParsingConfig().getDataFormat();
        boolean needsRules = (format == StreamRecordParsingConfigDTO.DataFormat.JSON 
                || format == StreamRecordParsingConfigDTO.DataFormat.CSV);
        boolean invalidRules = startStreamRequestDTO.getTransformationRules() == null 
                || startStreamRequestDTO.getTransformationRules().isEmpty();
        if (needsRules && invalidRules) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.transformationRules");
            validationResult.set(false);
        }
        
        // Create Transformation rules for RAW configurations
        if (format == StreamRecordParsingConfigDTO.DataFormat.RAW_BINARY 
                || format == StreamRecordParsingConfigDTO.DataFormat.RAW_TEXT) {
            addRawRules(startStreamRequestDTO);
        }
        
        // RAW TEXT
        if (startStreamRequestDTO.getStreamRecordParsingConfig().getDataFormat()
                == StreamRecordParsingConfigDTO.DataFormat.RAW_TEXT) {
            // Check body column
            if (startStreamRequestDTO.getStreamRecordParsingConfig().getRawTextBodyColumnName()
                    == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.streamRecordParsingConfig.rawTextBodyColumnName");
                validationResult.set(false);
            }
        }

        // RAW BINARY
        if (startStreamRequestDTO.getStreamRecordParsingConfig().getDataFormat()
                == StreamRecordParsingConfigDTO.DataFormat.RAW_BINARY) {
            // Check body column
            if (startStreamRequestDTO.getStreamRecordParsingConfig().getRawBinaryBodyColumnName()
                    == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.streamRecordParsingConfig.rawBinaryBodyColumnName");
                validationResult.set(false);
            }
        }
        if (!validationResult.get()) {
            return false;
        }

        if (startStreamRequestDTO.getTargetTableConf() == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.targetTableConfDTO");
            validationResult.set(false);
        }

        if (startStreamRequestDTO.getSourceSystemType() == null) {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.sourceSystemType");
            return false;
        }

        if (startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KAFKA) {
            if (startStreamRequestDTO.getKafkaConnectionConfig() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kafkaConnectionConfig");
                return false;
            }

            if (startStreamRequestDTO.getKafkaConnectionConfig().getSystemName() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.KafkaConnectionConfigDTO.clusterName");
                return false;
            }

            if (startStreamRequestDTO.getKafkaConsumerConfig() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerConfigDTO");
                return false;
            }


            if (startStreamRequestDTO.getKafkaConsumerConfig().getTopicName() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.KafkaConsumerOffsetsDTO.topicName");
                return false;
            }


        } else if (startStreamRequestDTO.getSourceSystemType() == StartStreamRequestDTO.SystemType.KINESIS) {

            if (startStreamRequestDTO.getKinesisConnectionConfig() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kinesisConnectionConfig");
                return false;
            }


            if (startStreamRequestDTO.getKinesisConsumerOffsets() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kinesisConsumerOffsets");
                return false;
            }

        } else {
            addValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.missingSource");
            return false;
        }

        if(startStreamRequestDTO.getThroughputConfig() != null) {
            if (startStreamRequestDTO.getThroughputConfig().getScheme() == null) {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.scheme");
                return false;
            }

            if (startStreamRequestDTO.getThroughputConfig().getScheme() == ThroughputConfigDTO.ThroughputScheme.MANUAL) {
                if(startStreamRequestDTO.getThroughputConfig().getManualConfig() == null) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.manualConfig");
                    return false;
                }
                if (startStreamRequestDTO.getThroughputConfig().getManualConfig().getMaxPartitionsPerWorker() == null) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.maxPartitionsPerWorker");
                    return false;
                }
                if (startStreamRequestDTO.getThroughputConfig().getManualConfig().getMaxPartitionsPerWorker() <= 0) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.maxPartitionsPerWorker");
                    return false;
                }
                if (startStreamRequestDTO.getThroughputConfig().getManualConfig().getMaxWorkers() != null &&
                        startStreamRequestDTO.getThroughputConfig().getManualConfig().getMaxWorkers() <= 0) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.maxWorkers");
                    return false;
                }
            } else if (startStreamRequestDTO.getThroughputConfig().getScheme() == ThroughputConfigDTO.ThroughputScheme.AUTO) {
                if(startStreamRequestDTO.getThroughputConfig().getAutoConfig() == null) {
                    addValidationErrorMessage(constraintValidatorContext,
                            "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.autoConfig");
                    return false;
                }

            } else {
                addValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.ThroughputConfigDto.missingScheme");
                return false;
            }

        }

        return validationResult.get();
    }

    @Override
    public void initialize(ValidStreamRequest constraintAnnotation) {

    }

    private void addValidationErrorMessage(ConstraintValidatorContext context, String template) {
        context
                .buildConstraintViolationWithTemplate("{" + template + "}")
                .addConstraintViolation();
    }
    
    private void addRawRules(StartStreamRequestDTO startStreamRequestDTO) {
        StreamRecordParsingConfigDTO parsingConfigDTO = startStreamRequestDTO.getStreamRecordParsingConfig();
        DataFormat format = parsingConfigDTO.getDataFormat();
        List<RecordFieldTranslationRuleDTO> rules = new ArrayList<>();
        if (format == DataFormat.RAW_BINARY) {
            RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO();
            rule.setTargetColumn(parsingConfigDTO.getRawBinaryBodyColumnName());
            rule.setDataType("BLOB");
            rule.setPropertyPath("");
            rule.setRequired(true);
            rules.add(rule);
            
            if (parsingConfigDTO.getRawBinaryTimestampColumnName() != null) {
                RecordFieldTranslationRuleDTO timestampRule = new RecordFieldTranslationRuleDTO();
                timestampRule.setDataType("TIMESTAMP");
                timestampRule.setTargetColumn(parsingConfigDTO.getRawBinaryTimestampColumnName());
                timestampRule.setPropertyPath("");
                timestampRule.setRequired(true);
                rules.add(timestampRule);
            }
        }
        if (format == DataFormat.RAW_TEXT) {
            RecordFieldTranslationRuleDTO rule = new RecordFieldTranslationRuleDTO();
            rule.setDataType("VARCHAR");
            rule.setTargetColumn(parsingConfigDTO.getRawTextBodyColumnName());
            rule.setPropertyPath("");
            rule.setRequired(true);
            rules.add(rule);
            
            if (parsingConfigDTO.getRawTextTimestampColumnName() != null) {
                RecordFieldTranslationRuleDTO timestampRule = new RecordFieldTranslationRuleDTO();
                timestampRule.setDataType("TIMESTAMP");
                timestampRule.setTargetColumn(parsingConfigDTO.getRawTextTimestampColumnName());
                timestampRule.setPropertyPath("");
                timestampRule.setRequired(true);
                rules.add(timestampRule);
            }
        }
        startStreamRequestDTO.setTransformationRules(rules);
    }
}
