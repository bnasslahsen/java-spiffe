package io.spiffe.workloadapi;

import io.grpc.Status;
import io.spiffe.exception.JwtSvidException;
import io.spiffe.workloadapi.DefaultWorkloadApiClient.ClientOptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The fetch timeout of a client created by {@link DefaultWorkloadApiClient#newClient(ClientOptions)}, over a real
 * Netty transport.
 */
// a call that ignores the timeout would block forever, so the tests fail instead of hanging
@Timeout(30)
class FetchTimeoutTest {

    private static final Duration FETCH_TIMEOUT = Duration.ofMillis(300);

    @Test
    void oneShotCallTimesOut_andWatchStaysOpen() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (WorkloadApiServer server = WorkloadApiServer.tcp();
             WorkloadApiClient client = DefaultWorkloadApiClient.newClient(ClientOptions.builder()
                     .spiffeSocketPath(server.address().toString())
                     .fetchTimeout(FETCH_TIMEOUT)
                     .build())) {
            RecordingWatcher<X509Context> watcher = new RecordingWatcher<>();
            client.watchX509Context(watcher);
            watcher.awaitUpdate();
            server.awaitOpenStreams(1, Duration.ofSeconds(5));
            server.holdJwtSvidRequests(release);

            long start = System.nanoTime();
            JwtSvidException e = assertThrows(JwtSvidException.class, () -> client.fetchJwtSvid("aud1"));
            long elapsed = System.nanoTime() - start;

            assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(e).getCode());
            assertEquals(1, server.jwtSvidRequests());
            assertTrue(elapsed >= FETCH_TIMEOUT.toNanos(), "failed early: " + Duration.ofNanos(elapsed));
            assertTrue(elapsed < FETCH_TIMEOUT.plusSeconds(5).toNanos(), "failed late: " + Duration.ofNanos(elapsed));

            // the watch, open for more than twice the timeout by now, is neither cancelled nor reported as failed
            Thread.sleep(FETCH_TIMEOUT.toMillis());
            assertEquals(1, server.openStreams());
            assertEquals(0, server.cancelledStreams());
            assertEquals(Collections.emptyList(), watcher.errors());
        } finally {
            release.countDown();
        }
    }
}
