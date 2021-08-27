package com.teradata.streams.sitecoordinator.constants;

public class TeradataSQLEConstants {
    public enum AccessRight {
        INSERT("I"),
        RETRIEVE_OR_SELECT("R");

        private final String code;

        AccessRight(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }

    public enum TableKind {
        TABLE_WITH_OR_WITHOUT_PARTITION_AND_PI("T"),
        FOREIGN_SERVER_OBJECT("K");

        private final String code;

        TableKind(String code) {
            this.code = code;
        }

        public String code() {
            return code;
        }
    }
}
