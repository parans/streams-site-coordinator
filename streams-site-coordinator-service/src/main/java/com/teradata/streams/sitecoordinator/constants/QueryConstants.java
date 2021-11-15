package com.teradata.streams.sitecoordinator.constants;

public class QueryConstants {
    public static final String GET_TABLES_BTEQ_QUERY = "\n" +
            " SELECT tv.TableName FROM \"DBC\".Tables tv, \n" +
            " (\n" +
            // This fetches all tables where the user has CreateTable access on All tables in the database
            "    SELECT DatabaseName, TableName FROM ( \n" +
            "        SELECT DatabaseName, TableName FROM dbc.AllRightsV  \n" +
            "          WHERE ? IN  (SELECT UserName FROM dbc.AllRightsV \n" +
            "                            WHERE DatabaseName = ? AND AccessRight = 'CT') \n" +
            "          AND AccessRight = ? AND DatabaseName = ? AND TableName <> 'ALL' \n" +
            "     UNION \n" +
            // This fetches all tables where the user has Insert access on select tables in the database
            "        SELECT DatabaseName, TableName FROM dbc.AllRightsV  \n" +
            "          WHERE DatabaseName = ? \n" +
            "          AND UserName = ? \n" +
            "          AND AccessRight = ?           \n" +
            "          AND TableName <> 'ALL'  \n" +
            "     UNION \n" +
            "        SELECT DatabaseName, TableName  \n" +
            "          FROM dbc.RoleMembersV rm  \n" +
            "          JOIN dbc.AllRoleRightsV arr  \n" +
            "          ON rm.RoleName = arr.RoleName  \n" +
            "          WHERE rm.Grantee IN (?)" +
            "          AND AccessRight = ? \n" +
            "          AND DatabaseName = ? \n" +
            "    ) TableNames \n" +
            " ) l \n" +
            " WHERE tv.TableName = l.TableName AND tv.DatabaseName = l.DatabaseName AND tv.TableKind = ? " +
            " ORDER BY tv.TableName(CS);";

    public static final String GET_DATABASES_QUERY = "SELECT Distinct DatabaseName FROM ( \n" +
            // This fetches all databases where the user has Insert access
            "  SELECT Distinct DatabaseName FROM dbc.AllRightsV  \n" +
            "  WHERE UserName IN (?) and AccessRight = 'I'\n" +
            "  UNION\n" +
            "  SELECT Distinct DatabaseName  \n" +
            "  FROM dbc.RoleMembersV rm  \n" +
            "  JOIN dbc.AllRoleRightsV arr  \n" +
            "  ON rm.RoleName = arr.RoleName  \n" +
            "  WHERE rm.Grantee IN (?) and AccessRight = 'I' \n" +
            ") DBSName \n" +
            "ORDER BY DatabaseName(CS);";

    public static final String CHECK_DATABASE_EXISTS_QUERY = "SELECT Distinct DatabaseName FROM ( \n" +
            // This fetches all databases where the user has Insert access
            "  SELECT Distinct DatabaseName FROM dbc.AllRightsV  \n" +
            "  WHERE UserName IN (?) \n" +
            "        AND AccessRight = ? \n" +
            "  UNION\n" +
            "  SELECT Distinct DatabaseName  \n" +
            "  FROM dbc.RoleMembersV rm  \n" +
            "  JOIN dbc.AllRoleRightsV arr  \n" +
            "  ON rm.RoleName = arr.RoleName  \n" +
            "  WHERE rm.Grantee IN (?) " +
            "       AND AccessRight = ? \n" +
            ") DBSName \n" +
            // checks if the database is in the list of databases returned from the above sub query
            " WHERE DatabaseName = ? \n" +
            "ORDER BY DatabaseName(CS);";

    private QueryConstants() {
    }
}
