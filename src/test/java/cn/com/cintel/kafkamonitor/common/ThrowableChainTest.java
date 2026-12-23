package cn.com.cintel.kafkamonitor.common;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

/** ThrowableChain 纯单测：根因消息、自环 cause、contains 与各 fallback 分支。 */
class ThrowableChainTest {

    private static class SelfCausedException extends RuntimeException {
        SelfCausedException(String message) { super(message); }

        @Override
        public synchronized Throwable getCause() { return this; }
    }

    @Test
    void rootAndRootMessageWalkToDeepestCause() {
        Throwable root = new IOException("disk full");
        Throwable t = new IllegalStateException("middle", new RuntimeException("outer", root));

        assertSame(root, ThrowableChain.root(t));
        assertEquals("disk full", ThrowableChain.rootMessage(t, "fallback"));
        assertEquals("disk full", ThrowableChain.rootMessage(t, "fallback", true));
    }

    @Test
    void selfCausedThrowableDoesNotLoop() {
        Throwable self = new SelfCausedException("self root");
        assertSame(self, ThrowableChain.root(self));
        assertEquals("self root", ThrowableChain.rootMessage(self, "fallback"));
        assertTrue(ThrowableChain.contains(self, SelfCausedException.class));
        assertFalse(ThrowableChain.contains(self, IOException.class));

        Throwable wrapped = new RuntimeException("wrapper", self);
        assertSame(self, ThrowableChain.root(wrapped));
        assertEquals("self root", ThrowableChain.rootMessage(wrapped, "fallback"));
        assertTrue(ThrowableChain.contains(wrapped, SelfCausedException.class));
    }

    @Test
    void containsMatchesAnyTypeInChainAndHandlesNull() {
        Throwable t = new IllegalStateException("outer", new TimeoutException("timed out"));

        assertTrue(ThrowableChain.contains(t, IllegalStateException.class));
        assertTrue(ThrowableChain.contains(t, RuntimeException.class));
        assertTrue(ThrowableChain.contains(t, TimeoutException.class));
        assertTrue(ThrowableChain.contains(t, Exception.class));
        assertFalse(ThrowableChain.contains(t, IOException.class));
        assertFalse(ThrowableChain.contains(null, IOException.class));
    }

    @Test
    void nullAndBlankRootMessageUseFallbackPerPolicy() {
        Throwable nullMsgRoot = new IllegalStateException();
        Throwable wrapped = new RuntimeException("wrapper", nullMsgRoot);

        Throwable nullMsgWrapper = new RuntimeException(null, nullMsgRoot);
        assertEquals("simple-class-name", ThrowableChain.rootMessage(wrapped, "simple-class-name"));
        assertEquals("null", ThrowableChain.rootMessage(nullMsgWrapper, String.valueOf(nullMsgWrapper.getMessage())));
        assertNull(ThrowableChain.root(null));
        assertEquals("fallback", ThrowableChain.rootMessage(null, "fallback"));

        Throwable blankRoot = new IllegalStateException("   ");
        Throwable blankWrapped = new RuntimeException("wrapper", blankRoot);
        assertEquals("   ", ThrowableChain.rootMessage(blankWrapped, "IllegalStateException"));
        assertEquals("   ", ThrowableChain.rootMessage(blankWrapped, "IllegalStateException", false));
        assertEquals("IllegalStateException", ThrowableChain.rootMessage(blankWrapped, "IllegalStateException", true));
    }
}
