package cn.com.cintel.kafkamonitor.service.admin;

import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class AdminCallTest {

    private final AdminCall adminCall = new DefaultAdminCall();

    @Test
    void awaitReturnsValueOnSuccess() {
        assertEquals("ok", adminCall.await(KafkaFuture.completedFuture("ok"), 100, "op", "c"));
    }

    @Test
    void awaitKeepsRootCauseOfExecutionException() throws Exception {
        KafkaFuture<String> future = mock(KafkaFuture.class);
        TimeoutException timeout = new TimeoutException("timeout");
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException(timeout));

        AdminCallException ex = assertThrows(AdminCallException.class,
                () -> adminCall.await(future, 100, "查询消费者组详情", "c"));

        assertSame(timeout, ex.getCause());
        assertTrue(ex.getCause() instanceof TimeoutException);
        assertEquals("c", ex.getClusterName());
        assertEquals("查询消费者组详情", ex.getOperation());
    }

    @Test
    void awaitKeepsDirectTimeoutCause() throws Exception {
        KafkaFuture<String> future = mock(KafkaFuture.class);
        TimeoutException timeout = new TimeoutException("direct timeout");
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(timeout);

        AdminCallException ex = assertThrows(AdminCallException.class,
                () -> adminCall.await(future, 100, "查询消费者组位点", "c"));

        assertSame(timeout, ex.getCause());
    }

    @Test
    void awaitRestoresInterruptFlagAndKeepsCause() throws Exception {
        KafkaFuture<String> future = mock(KafkaFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException("stop"));

        try {
            AdminCallException ex = assertThrows(AdminCallException.class,
                    () -> adminCall.await(future, 100, "查询分区最新位点", "c"));
            assertTrue(ex.getCause() instanceof InterruptedException);
            assertTrue(Thread.currentThread().isInterrupted(), "中断标志应被恢复");
        } finally {
            Thread.interrupted(); // 清理测试线程上的中断标志
        }
    }
}
