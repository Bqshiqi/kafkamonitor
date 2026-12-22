package cn.com.cintel.kafkamonitor.event;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ClusterConfigChangedEventTest {

    @Test
    void renameCallsActionTwiceWithNewNameFirst() {
        List<String> names = new ArrayList<>();
        new ClusterConfigChangedEvent("new", "old").forEachAffectedName(names::add);
        assertEquals(List.of("new", "old"), names);
    }

    @Test
    void singleArgConstructorCallsActionOnce() {
        List<String> names = new ArrayList<>();
        new ClusterConfigChangedEvent("c").forEachAffectedName(names::add);
        assertEquals(List.of("c"), names);
    }

    @Test
    void oldNameEqualToCurrentIsDeduplicated() {
        List<String> names = new ArrayList<>();
        new ClusterConfigChangedEvent("c", "c").forEachAffectedName(names::add);
        assertEquals(List.of("c"), names);
    }
}
