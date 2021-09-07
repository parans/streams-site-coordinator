package com.teradata.streams.sitecoordinator.constants;

public class ErrorMessageTemplates {

    private ErrorMessageTemplates() {
    }

    public static final String ASSUME_ROLE_ERROR_MESSAGE = "There was an error in assuming the role - {0}. " +
            "Please verify that the role exists and has a trust relationship established with the Teradata account.";

}
