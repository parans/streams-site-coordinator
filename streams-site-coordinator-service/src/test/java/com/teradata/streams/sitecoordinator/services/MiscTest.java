package com.teradata.streams.sitecoordinator.services;

import static org.junit.jupiter.api.Assertions.*;

import java.util.LinkedList;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

import com.teradata.streams.sitecoordinator.dto.worker.ErrorDefinitionDTO;
import com.teradata.streams.sitecoordinator.services.impl.ErrorAggregatorServiceImpl;

class MiscTest {
	
	@Test
	void test() {
		Random r = new Random();
		final long l = r.nextLong();
		final long k = l + 5;
		LinkedList<ErrorDefinitionDTO> internal = new LinkedList<>();
		LinkedList<ErrorDefinitionDTO> el = new LinkedList<>();
		IntStream.range(0, 5).forEach( i-> {
			ErrorDefinitionDTO edto = new ErrorDefinitionDTO();
			edto.setPartitionId(UUID.randomUUID().toString());
			edto.setTimestamp(l + i);
			internal.add(edto);
			
			ErrorDefinitionDTO edto2 = new ErrorDefinitionDTO();
			edto2.setPartitionId(UUID.randomUUID().toString());
			edto2.setTimestamp(k+i);
			el.add(edto2);
		});
		
		ErrorAggregatorServiceImpl.mergeList(internal, el);
		long prev = internal.getFirst().getTimestamp();
		for(int i=1; i<internal.size(); i++) {
			assertTrue(internal.get(i).getTimestamp() > prev);
			prev = internal.get(i).getTimestamp();
		}
	}
	
	@Test
	void testInverse() {
		Random r = new Random();
		final long l = r.nextLong();
		final long k = l - 1000L;
		LinkedList<ErrorDefinitionDTO> internal = new LinkedList<>();
		LinkedList<ErrorDefinitionDTO> el = new LinkedList<>();
		IntStream.range(0, 5).forEach( i-> {
			ErrorDefinitionDTO edto = new ErrorDefinitionDTO();
			edto.setPartitionId(UUID.randomUUID().toString());
			edto.setTimestamp(l + i);
			internal.add(edto);
			
			ErrorDefinitionDTO edto2 = new ErrorDefinitionDTO();
			edto2.setPartitionId(UUID.randomUUID().toString());
			edto2.setTimestamp(k+i);
			el.add(edto2);
		});
		
		ErrorAggregatorServiceImpl.mergeList(internal, el);
		long prev = internal.getFirst().getTimestamp();
		for(int i=1; i<internal.size(); i++) {
			assertTrue(internal.get(i).getTimestamp() > prev);
			prev = internal.get(i).getTimestamp();
		}
	}
	
	@Test
	void testInterleaved() {
		Random r = new Random();
		final long l = r.nextLong();
		final long k = l - 1;
		LinkedList<ErrorDefinitionDTO> internal = new LinkedList<>();
		LinkedList<ErrorDefinitionDTO> el = new LinkedList<>();
		IntStream.range(0, 5).forEach( i-> {
			ErrorDefinitionDTO edto = new ErrorDefinitionDTO();
			edto.setPartitionId(UUID.randomUUID().toString());
			edto.setTimestamp(l + i);
			internal.add(edto);
			
			ErrorDefinitionDTO edto2 = new ErrorDefinitionDTO();
			edto2.setPartitionId(UUID.randomUUID().toString());
			edto2.setTimestamp(k+i*2);
			el.add(edto2);
		});
		
		ErrorAggregatorServiceImpl.mergeList(internal, el);
		long prev = internal.getFirst().getTimestamp();
		for(int i=1; i<internal.size(); i++) {
			assertTrue(internal.get(i).getTimestamp() >= prev);
			prev = internal.get(i).getTimestamp();
		}
	}

}
