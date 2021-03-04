package com.teradata.streams.sitecoordinator.dto.stream;

import io.swagger.v3.oas.annotations.media.Schema;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import java.util.List;
@Schema(
        name = "TargetTableConf",
        description = "Details of target database table and its data schema/rules")
public class TargetTableConfDTO {
    @NotBlank(message="TargetTableConf->tableName should not be blank")
    @Schema(name = "tableName",
            example = "EVENTS_TABLE",
            description = "Database table name")
    private String tableName;

    @NotBlank(message="TargetTableConf->databaseName should not be blank")
    @Schema(name = "databaseName",
            example = "user1",
            description = "Database name")
    private String databaseName;

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }

    public String getDatabaseName() {
        return databaseName;
    }

    public void setDatabaseName(String databaseName) {
        this.databaseName = databaseName;
    }

    @Override
    public String toString() {
        return "TargetTableConfDTO{" +
                "tableName='" + tableName + '\'' +
                ", databaseName='" + databaseName + '\'' +
                '}';
    }
}
