package com.teradata.streams.sitecoordinator.services;

import static org.junit.jupiter.api.Assertions.*;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import com.teradata.streams.sitecoordinator.dto.worker.ErrorAggregate;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorCategory;
import com.teradata.streams.sitecoordinator.dto.worker.ErrorDefinitionDTO;
import com.teradata.streams.sitecoordinator.services.impl.ErrorAggregatorServiceImpl;

class ErrorAggregatorServiceTest {

	ErrorAggregatorService eagService;
	List<ErrorAggregate> internal;
	SecureRandom r;

	private class CustomErrorAggregatorService extends ErrorAggregatorServiceImpl {

		CustomErrorAggregatorService(long window) {
			super(window);
		}

		@Override
		protected void reportErrorAggreagtes(ErrorAggregate errorAggregate) {
			internal.add(errorAggregate);
		}
	}

	public ErrorAggregatorServiceTest() {
		eagService = new CustomErrorAggregatorService(30*1000);
		internal = new LinkedList<ErrorAggregate>();
		r = new SecureRandom();
	}

	@Disabled
	@Test
	void test() {
		final int consumed = 100;
		IntStream.range(0, 3).forEach( i -> {
			final List<ErrorDefinitionDTO> errList = new ArrayList<>();
			IntStream.range(0, 5).forEach(idx -> {
				ErrorDefinitionDTO edto = new ErrorDefinitionDTO();
				edto.setStreamId("constant_stream_id");
				edto.setErrorCategory(ErrorCategory.values()[r.nextInt(5)]);
				edto.setTimestamp(System.currentTimeMillis());
				edto.setTotalConsumed(consumed);
				try {
					Thread.sleep(2000);
				} catch (InterruptedException e) {
					// TODO Auto-generated catch block
					e.printStackTrace();
				}
				errList.add(edto);
			});
			try {
				eagService.reportError("constant_stream_id", errList);
				Thread.sleep(15000L);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		});

		assertEquals(3, internal.size());
		internal.forEach( item -> {
			assertTrue(item.getTotalErrors()<=10);
			assertTrue(item.getTotalConsumed() <= 1000);
		});
	}

}
