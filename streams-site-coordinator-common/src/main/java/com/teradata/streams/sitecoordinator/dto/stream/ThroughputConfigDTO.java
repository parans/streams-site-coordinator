package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotNull;

@Schema(
        name = "ThroughputConfig",
        description = "A configuration to provision the workers for the stream")
public class ThroughputConfigDTO {

    public enum ThroughputScheme {
        MANUAL,
        AUTO
    }

    public enum ProvisioningModel {
        LOW, MEDIUM, HIGH
    }

    public static class ManualThroughputSchemeConfig {

        @Schema(name="maxWorkers",
                example = "2",
                description = "this param indicates the maximum number of workers")
        private Integer maxWorkers;

        @NotNull(message = "manualThroughputSchemeConfig -> maxPartitionsPerWorker should not be null")
        @Schema(name="maxPartitionsPerWorker",
                description = "this param indicates how many partitions to allocate per worker",
                example = "3")
        private Integer maxPartitionsPerWorker;

        public Integer getMaxWorkers() {
            return maxWorkers;
        }

        public void setMaxWorkers(Integer maxWorkers) {
            this.maxWorkers = maxWorkers;
        }

        public Integer getMaxPartitionsPerWorker() {
            return maxPartitionsPerWorker;
        }

        public void setMaxPartitionsPerWorker(Integer maxPartitionsPerWorker) {
            this.maxPartitionsPerWorker = maxPartitionsPerWorker;
        }

        @Override
        public String toString() {
            return "ManualThroughputSchemeConfig{" +
                    "maxWorkers=" + maxWorkers +
                    ", maxPartitionsPerWorker=" + maxPartitionsPerWorker +
                    '}';
        }
    }

    public static class AutoThroughputSchemeConfig {
        @NotNull(message = "AutoThroughputSchemeConfig->provisioningModel should not be null")
        @Schema(name = "provisioningModel",
                example = "LOW",
                description = "Provisioning model LOW, MEDIUM, HIGH")
        private ProvisioningModel provisioningModel;

        public ProvisioningModel getProvisioningModel() {
            return provisioningModel;
        }

        public void setProvisioningModel(ProvisioningModel provisioningModel) {
            this.provisioningModel = provisioningModel;
        }

        @Override
        public String toString() {
            return "AutoThroughputSchemeConfig{" +
                    "provisioningModel=" + provisioningModel +
                    '}';
        }
    }

    @NotNull(message = "ThroughputConfig->throughputScheme should not be null")
    @Schema(name = "scheme",
            example = "AUTO",
            description = "throughput scheme MANUAL or AUTO")
    private ThroughputScheme scheme;

    @Schema(name = "manualConfig",
            description = "Manual throughput scheme configuration")
    private ManualThroughputSchemeConfig manualConfig;

    @Schema(name = "autoConfig",
            description = "Automatic throughput scheme configuration")
    private AutoThroughputSchemeConfig autoConfig;

    public ThroughputScheme getScheme() {
        return scheme;
    }

    public void setScheme(ThroughputScheme scheme) {
        this.scheme = scheme;
    }

    public ManualThroughputSchemeConfig getManualConfig() {
        return manualConfig;
    }

    public void setManualConfig(ManualThroughputSchemeConfig manualConfig) {
        this.manualConfig = manualConfig;
    }

    public AutoThroughputSchemeConfig getAutoConfig() {
        return autoConfig;
    }

    public void setAutoConfig(AutoThroughputSchemeConfig autoConfig) {
        this.autoConfig = autoConfig;
    }

    @Override
    public String toString() {
        return "ThroughputConfigDTO{" +
                "scheme=" + scheme +
                ", manualConfig=" + manualConfig +
                ", autoConfig=" + autoConfig +
                '}';
    }
}
