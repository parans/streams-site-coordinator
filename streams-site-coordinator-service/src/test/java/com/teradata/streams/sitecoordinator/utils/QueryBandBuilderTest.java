package com.teradata.streams.sitecoordinator.utils;

import com.teradata.streams.sitecoordinator.util.QueryBandBuilder;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import static com.teradata.streams.sitecoordinator.util.QueryBandBuilder.*;
import static org.junit.Assert.assertThrows;

public class QueryBandBuilderTest {

    @Test
    void testQueryBandBuilder_defaultConstructor() throws Exception {
        QueryBandBuilder qb = new QueryBandBuilder();

        String result = qb.sqlQuery();
        String expected = "SET QUERY_BAND='ApplicationName=VantageStreams;' FOR SESSION";

        //verify
        Assertions.assertEquals(result, expected);
    }

    @Test
    void testQueryBandBuilder_constructor_adds() throws Exception {
        QueryBandBuilder qb = new QueryBandBuilder();
        qb.add(VS_STREAM_ID, "awesome");
        qb.add(VS_STREAM_NAME, null);

        String result = qb.sqlQuery();
        String expected = "SET QUERY_BAND='ApplicationName=VantageStreams;StreamId=awesome;StreamName=;' FOR SESSION";

        //verify
        Assertions.assertEquals(result, expected);
    }

    @Test
    void testQueryBandBuilder_constructor_with_params() throws Exception {
        QueryBandBuilder qb = new QueryBandBuilder("aaa;bbb=;ccc=ddd;");

        String result = qb.sqlQuery();
        String expected = "SET QUERY_BAND='ApplicationName=VantageStreams;aaa=;bbb=;ccc=ddd;' FOR SESSION";

        //verify
        Assertions.assertEquals(result, expected);
    }

    @Test
    void testQueryBandBuilder_remove() throws Exception {
        QueryBandBuilder qb = new QueryBandBuilder("aaa;bbb=;ccc=ddd;");
        qb.remove("Aaa");
        qb.remove("bbB");

        String result = qb.sqlQuery();
        String expected = "SET QUERY_BAND='ApplicationName=VantageStreams;ccc=ddd;' FOR SESSION";

        //verify
        Assertions.assertEquals(result, expected);
    }

    @Test
    void testQueryBandBuilder_change_existing() throws Exception {
        QueryBandBuilder qb = new QueryBandBuilder();
        qb.add(VS_VERSION, "custom");

        String result = qb.sqlQuery();
        String expected = "SET QUERY_BAND='ApplicationName=VantageStreams;Version=custom;' FOR SESSION";

        //verify
        Assertions.assertEquals(result, expected);
    }
}
