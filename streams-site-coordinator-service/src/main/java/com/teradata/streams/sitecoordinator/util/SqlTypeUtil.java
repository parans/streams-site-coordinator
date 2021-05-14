package com.teradata.streams.sitecoordinator.util;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

/**
 * Just a class to reference configurable maxlength of types
 */

@Service
public class SqlTypeUtil {

    @Value("${site-coordinator.stream.db.type.blob-size:1024_000}")
    private static int blobSize;

    @Value("${site-coordinator.stream.db.type.varchar-size:255}")
    private static int varCharSize;

    public static enum SqlTypeReference {
        TIMESTAMP("TIMESTAMP", 0),
        VARCHAR("VARCHAR", varCharSize),
        BLOB("BLOB", blobSize);

        int maxLength;
        String type;

        public String getType() {
            return type;
        }

        public int getMaxLength() {
            return maxLength;
        }


        SqlTypeReference(String type, int maxLength) {
            this.type = type;
            this.maxLength = maxLength;
        }
    }
}
