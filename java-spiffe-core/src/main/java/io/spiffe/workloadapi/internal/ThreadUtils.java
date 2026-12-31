package io.spiffe.workloadapi.internal;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class ThreadUtils {

    private ThreadUtils() {
    }

    /**
     * Waits until the latch has counted down to zero, or until the timeout elapses. A zero timeout waits without a
     * deadline. The timeout is not rounded, so sub-second timeouts are honored. A timeout too long to be represented
     * in nanoseconds (about 292 years) is capped to that.
     *
     * @param latch   the latch to wait for
     * @param timeout the maximum time to wait, or zero to wait without a deadline
     * @return {@code true} if the count reached zero, {@code false} if the timeout elapsed first
     * @throws InterruptedException if the current thread is interrupted while waiting
     */
    public static boolean await(final CountDownLatch latch, final Duration timeout) throws InterruptedException {
        if (timeout.isZero()) {
            latch.await();
            return true;
        }
        return latch.await(toNanosSaturated(timeout), TimeUnit.NANOSECONDS);
    }

    /**
     * Creates the exception thrown when a source times out waiting for its first update. The last error retried
     * before the timeout, if any, is appended to the message and set as the cause, so that the exception says why
     * no update arrived.
     *
     * @param message        the message, without the error
     * @param lastRetryError the last error retried before the timeout, or {@code null} if there was none
     * @return the exception to throw
     */
    public static TimeoutException initTimeoutException(final String message, final Throwable lastRetryError) {
        if (lastRetryError == null) {
            return new TimeoutException(message);
        }
        String reason = lastRetryError.getMessage() != null ? lastRetryError.getMessage() : lastRetryError.toString();
        TimeoutException e = new TimeoutException(message + "; last error: " + reason);
        e.initCause(lastRetryError);
        return e;
    }

    private static long toNanosSaturated(final Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException e) {
            return duration.isNegative() ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }
}
