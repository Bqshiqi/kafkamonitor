package cn.com.cintel.kafkamonitor.service;

import cn.com.cintel.kafkamonitor.entity.KafkaCluster;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 纯单测：逐集群失败隔离、失败回调与空列表（ADR-0079，无 Spring 上下文）。 */
class ScheduledClusterScanTest {

    @Test
    void allSuccessRunsInOrder() {
        List<String> visited = new ArrayList<>();
        List<String> failures = new ArrayList<>();

        ScheduledClusterScan.run(clusters("a", "b", "c"), visited::add,
                (name, e) -> failures.add(name));

        assertEquals(List.of("a", "b", "c"), visited);
        assertTrue(failures.isEmpty());
    }

    @Test
    void partialFailureIsIsolatedAndReportedToCallback() {
        IllegalStateException boom = new IllegalStateException("broker down");
        List<String> visited = new ArrayList<>();
        List<String> failedNames = new ArrayList<>();
        List<Exception> caught = new ArrayList<>();

        ScheduledClusterScan.run(clusters("a", "b", "c"), name -> {
            visited.add(name);
            if ("b".equals(name)) throw boom;
        }, (name, e) -> {
            failedNames.add(name);
            caught.add(e);
        });

        assertEquals(List.of("a", "b", "c"), visited);
        assertEquals(List.of("b"), failedNames);
        assertEquals(1, caught.size());
        assertSame(boom, caught.get(0));
        assertEquals("broker down", caught.get(0).getMessage());
    }

    @Test
    void emptyListDoesNothing() {
        ScheduledClusterScan.run(List.of(),
                name -> fail("不应执行"),
                (name, e) -> fail("不应回调"));
    }

    private static List<KafkaCluster> clusters(String... names) {
        List<KafkaCluster> result = new ArrayList<>();
        for (String name : names) {
            result.add(KafkaCluster.builder().clusterName(name).build());
        }
        return result;
    }
}
