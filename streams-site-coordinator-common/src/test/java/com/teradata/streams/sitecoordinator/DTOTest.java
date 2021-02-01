package com.teradata.streams.sitecoordinator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.teradata.streams.common.dto.ErrorDTO;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Date;


public class DTOTest {
    private static final Logger log = LoggerFactory.getLogger(DTOTest.class);

    @Test
    public void testErrorDTOtoJson() throws Exception {
        ErrorDTO error = new ErrorDTO();
        error.setMessage("No error");
        error.setTimestamp(new Date());
        ObjectMapper mapper = new ObjectMapper();
        String ejson = mapper.writer().writeValueAsString(error);
        log.info(ejson);
    }

}