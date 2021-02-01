package com.teradata.streams.sitecoordinator.examples;

import java.util.Collections;
import java.util.List;

/**
 * Examples of some of the operations we might want to do using the Teradata JDBC driver and/or the platform SQLE APIs
 */
public class TeradataDatabaseExamples {

    public void testDatabaseSystem() {
        // TODO: try to create the connection and catch and report any exceptions
    }

    public void listNodesForDatabaseSystem() {
        // TODO: call the API in the control plane that describes the nodes
    }

    public List<String> listDatabasesInDatabaseSystem() {
        // TODO: query the system catalog; I believe that the following works, but need to confirm:
        // select DatabaseName from dbc.DatabasesVX order by DatabaseName
        return Collections.emptyList();
    }

    public List<String> listTablesInDatabase(String databasesName) {
        // TODO: query the system catalog; I believe that the following works, but need to confirm:
        // select TableName from  dbc.TablesVX where TableKind = 'T' and DatabaseName = ? order by TableName
        return Collections.emptyList();
    }

    public void materializeStagedRecords() {
        // TODO: run the INSERT-SELECT using the Teradata JDBC driver
        // see https://docs.teradata.com/r/FaWs8mY5hzBqFVoCapztZg/GOgV_~YlVdLTK98CF4MnLg for more details
        // e.g. insert into <target table> select <column set> from <query grid or NOS table>
    }

}
