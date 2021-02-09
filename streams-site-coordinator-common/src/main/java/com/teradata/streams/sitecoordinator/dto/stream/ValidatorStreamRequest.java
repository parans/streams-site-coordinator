package com.teradata.streams.sitecoordinator.dto.stream;

import javax.validation.ConstraintValidator;
import javax.validation.ConstraintValidatorContext;

public class ValidatorStreamRequest implements ConstraintValidator<ValidStreamRequest, Object> {
    @Override
    public boolean isValid(Object o, ConstraintValidatorContext constraintValidatorContext) {
        StartStreamRequestDTO startStreamRequestDTO = (StartStreamRequestDTO) o;

        if (startStreamRequestDTO == null) {
            setValidationErrorMessage(constraintValidatorContext,
                    "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO");
            return false;
        }


        if (startStreamRequestDTO.getStreamId() == null) {
            setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.streamId");
            return false;
        }

        if (startStreamRequestDTO.gettDConnectionConfig() == null) {
            setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.tDConnectionConfig");
            return false;
        }


        if (startStreamRequestDTO.getTargetTableConfDTO() == null) {
            setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.targetTableConfDTO");
            return false;
        }


        if (startStreamRequestDTO.getSourceSystemType() == null) {
            setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.sourceSystemType");
            return false;
        }

        if (startStreamRequestDTO.getSourceSystemType() == SystemType.KAFKA) {
            if (startStreamRequestDTO.getKafkaConnectionConfig() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kafkaConnectionConfig");
                return false;
            }


            if (startStreamRequestDTO.getKafkaConsumerOffsets() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kafkaConsumerOffsets");
                return false;
            }


            if (startStreamRequestDTO.getKafkaConnectionConfig().getClusterName() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.KafkaConnectionConfigDTO.clusterName");
                return false;
            }


            if (startStreamRequestDTO.getKafkaConnectionConfig().getProperties() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.KafkaConnectionConfigDTO.properties");
                return false;
            }

            if (startStreamRequestDTO.getKafkaConsumerOffsets() == null) {
                setValidationErrorMessage(constraintValidatorContext,
                        "com.teradata.streams.sitecoordinator.dto.stream.KafkaConsumerOffsetsDTO");
                return false;
            }


            if (startStreamRequestDTO.getKafkaConsumerOffsets().getTopicName() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.KafkaConsumerOffsetsDTO.topicName");
                return false;
            }


        } else if (startStreamRequestDTO.getSourceSystemType() == SystemType.KINESIS) {

            if (startStreamRequestDTO.getKinesisConnectionConfig() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kinesisConnectionConfig");
                return false;
            }


            if (startStreamRequestDTO.getKinesisConsumerOffsets() == null) {
                setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.kinesisConsumerOffsets");
                return false;
            }

        } else {
            setValidationErrorMessage(constraintValidatorContext, "com.teradata.streams.sitecoordinator.dto.stream.StartStreamRequestDTO.missingSource");
            return false;
        }

        return true;
    }

    @Override
    public void initialize(ValidStreamRequest constraintAnnotation) {

    }

    private void setValidationErrorMessage(ConstraintValidatorContext context, String template) {
        context.disableDefaultConstraintViolation();
        context
                .buildConstraintViolationWithTemplate("{" + template + "}")
                .addConstraintViolation();
    }
}
