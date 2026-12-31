package io.spiffe.workloadapi;

import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import io.spiffe.exception.JwtBundleException;
import io.spiffe.exception.JwtSvidException;
import io.spiffe.exception.X509BundleException;
import io.spiffe.exception.X509ContextException;
import io.spiffe.spiffeid.SpiffeId;
import io.spiffe.workloadapi.DefaultWorkloadApiClient.ClientOptions;
import io.spiffe.workloadapi.grpc.Workload;
import org.junit.Rule;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The fetch timeout of {@link DefaultWorkloadApiClient}: the deadline of the one-shot calls, which the watches don't
 * have.
 */
// a call that ignores the timeout would block forever, so the tests fail instead of hanging
@Timeout(30)
class DefaultWorkloadApiClientFetchTimeoutTest {

    private static final Duration FETCH_TIMEOUT = Duration.ofMillis(300);
    // Bound on how long after the timeout a call may end, generous so that a loaded machine doesn't fail the test
    private static final Duration SLACK = Duration.ofSeconds(5);
    private static final String TOKEN = "header.payload.signature";

    @Rule
    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();
    private final SilentWorkloadApi silentWorkloadApi = new SilentWorkloadApi();
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private DefaultWorkloadApiClient client;

    @AfterEach
    void tearDown() {
        silentWorkloadApi.endCalls();
        if (client != null) {
            client.close();
        }
        executor.shutdownNow();
    }

    @Test
    void fetchX509Context_failsWithX509ContextException_whenTheWorkloadApiDoesNotAnswer() throws Exception {
        client = newClient(silentWorkloadApi, FETCH_TIMEOUT);
        X509ContextException e = assertTimesOut(X509ContextException.class, client::fetchX509Context);
        assertEquals("Error fetching X509Context: deadline exceeded, fetch timeout PT0.3S", e.getMessage());
    }

    @Test
    void fetchX509Bundles_failsWithX509BundleException_whenTheWorkloadApiDoesNotAnswer() throws Exception {
        client = newClient(silentWorkloadApi, FETCH_TIMEOUT);
        X509BundleException e = assertTimesOut(X509BundleException.class, client::fetchX509Bundles);
        assertEquals("Error fetching X.509 bundles: deadline exceeded, fetch timeout PT0.3S", e.getMessage());
    }

    @Test
    void fetchJwtSvid_failsWithJwtSvidException_whenTheWorkloadApiDoesNotAnswer() throws Exception {
        client = newClient(silentWorkloadApi, FETCH_TIMEOUT);
        SpiffeId subject = SpiffeId.parse("spiffe://example.org/workload-server");
        List<Executable> calls = Arrays.asList(
                () -> client.fetchJwtSvid("aud1", "aud2"),
                () -> client.fetchJwtSvid(subject, "aud1", "aud2"),
                () -> client.fetchJwtSvids("aud1", "aud2"),
                () -> client.fetchJwtSvids(subject, "aud1", "aud2"));
        for (Executable call : calls) {
            JwtSvidException e = assertTimesOut(JwtSvidException.class, call);
            assertEquals("Error fetching JWT SVID: deadline exceeded, fetch timeout PT0.3S", e.getMessage());
        }
    }

    @Test
    void fetchJwtBundles_failsWithJwtBundleException_whenTheWorkloadApiDoesNotAnswer() throws Exception {
        client = newClient(silentWorkloadApi, FETCH_TIMEOUT);
        JwtBundleException e = assertTimesOut(JwtBundleException.class, client::fetchJwtBundles);
        assertEquals("Error fetching JWT Bundles: deadline exceeded, fetch timeout PT0.3S", e.getMessage());
    }

    @Test
    void validateJwtSvid_failsWithJwtSvidException_whenTheWorkloadApiDoesNotAnswer() throws Exception {
        client = newClient(silentWorkloadApi, FETCH_TIMEOUT);
        JwtSvidException e = assertTimesOut(JwtSvidException.class, () -> client.validateJwtSvid(TOKEN, "aud1"));
        assertEquals("Error validating JWT SVID: deadline exceeded, fetch timeout PT0.3S", e.getMessage());
    }

    @Test
    void oneShotCalls_succeed_whenTheWorkloadApiAnswersWithinTheTimeout() throws Exception {
        client = newClient(new FakeWorkloadApi(), Duration.ofSeconds(30));

        assertEquals(1, client.fetchX509Context().getX509Svids().size());
        assertFalse(client.fetchX509Bundles().getBundles().isEmpty());
        assertFalse(client.fetchJwtBundles().getBundles().isEmpty());
        assertEquals(SpiffeId.parse("spiffe://example.org/workload-server"),
                client.fetchJwtSvid("aud1").getSpiffeId());
    }

    @Test
    void oneShotCalls_haveNoDeadline_byDefault() throws Exception {
        client = newClient(silentWorkloadApi, null);
        Context.CancellableContext context = Context.current().withCancellation();
        Future<?> fetch = executor.submit(() -> context.call(client::fetchX509Context));

        // much longer than the timeout of the other tests
        assertThrows(TimeoutException.class, () -> fetch.get(4 * FETCH_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
        assertTrue(silentWorkloadApi.calls.tryAcquire(5, TimeUnit.SECONDS), "the call didn't reach the server");

        // the caller's own context still ends the call
        context.cancel(null);
        ExecutionException e = assertThrows(ExecutionException.class, () -> fetch.get(5, TimeUnit.SECONDS));
        assertInstanceOf(X509ContextException.class, e.getCause());
        assertEquals("Error fetching X509Context", e.getCause().getMessage());
        assertEquals(Status.Code.CANCELLED, Status.fromThrowable(e.getCause()).getCode());
    }

    @Test
    void watch_isNotCutByTheTimeout() throws Exception {
        OpenStreamWorkloadApi workloadApi = new OpenStreamWorkloadApi();
        client = newClient(workloadApi, FETCH_TIMEOUT);
        Semaphore updates = new Semaphore(0);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        client.watchX509Context(new Watcher<X509Context>() {
            @Override
            public void onUpdate(X509Context update) {
                updates.release();
            }

            @Override
            public void onError(Throwable error) {
                errors.add(error);
            }
        });
        assertTrue(updates.tryAcquire(5, TimeUnit.SECONDS), "no first update");

        assertFalse(workloadApi.cancelled.await(4 * FETCH_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS),
                "the watch stream was cancelled");
        workloadApi.sendUpdate();

        assertTrue(updates.tryAcquire(5, TimeUnit.SECONDS), "no update after the timeout");
        assertEquals(1, workloadApi.streams.get());
        assertTrue(errors.isEmpty(), "errors: " + errors);
    }

    @Test
    void builder_rejectsNullZeroAndNegativeTimeouts() {
        ClientOptions.Builder builder = ClientOptions.builder();
        NullPointerException npe = assertThrows(NullPointerException.class, () -> builder.fetchTimeout(null));
        assertEquals("fetchTimeout must not be null", npe.getMessage());
        IllegalArgumentException zero = assertThrows(IllegalArgumentException.class,
                () -> builder.fetchTimeout(Duration.ZERO));
        assertEquals("fetchTimeout must be positive: PT0S", zero.getMessage());
        assertThrows(IllegalArgumentException.class, () -> builder.fetchTimeout(Duration.ofMillis(-1)));
    }

    @Test
    void options_carryTheTimeout() {
        assertNull(ClientOptions.builder().build().getFetchTimeout());
        ClientOptions options = ClientOptions.builder().fetchTimeout(FETCH_TIMEOUT).build();
        assertEquals(FETCH_TIMEOUT, options.getFetchTimeout());
        assertEquals(options, ClientOptions.builder().fetchTimeout(FETCH_TIMEOUT).build());
        assertEquals(options.hashCode(), ClientOptions.builder().fetchTimeout(FETCH_TIMEOUT).build().hashCode());
        assertNotEquals(options, ClientOptions.builder().build());
        assertTrue(options.toString().contains("fetchTimeout=PT0.3S"), options.toString());
    }

    @Test
    void timeoutLongerThanGrpcCanRepresent_isAccepted() throws Exception {
        client = newClient(new FakeWorkloadApi(), Duration.ofSeconds(Long.MAX_VALUE));
        assertEquals(1, client.fetchX509Context().getX509Svids().size());
    }

    // Asserts that the call fails with the given exception, caused by the deadline, neither before the timeout nor
    // long after it.
    private static <T extends Exception> T assertTimesOut(Class<T> type, Executable call) {
        long start = System.nanoTime();
        T e = assertThrows(type, call);
        long elapsed = System.nanoTime() - start;

        assertEquals(Status.Code.DEADLINE_EXCEEDED, Status.fromThrowable(e).getCode());
        assertTrue(elapsed >= FETCH_TIMEOUT.toNanos(), "failed early: " + Duration.ofNanos(elapsed));
        assertTrue(elapsed < FETCH_TIMEOUT.plus(SLACK).toNanos(), "failed late: " + Duration.ofNanos(elapsed));
        return e;
    }

    private DefaultWorkloadApiClient newClient(FakeWorkloadApi workloadApi, Duration fetchTimeout)
            throws IOException {
        return WorkloadApiClientTestUtil.create(workloadApi, grpcCleanup, fetchTimeout);
    }

    // Accepts every call and never answers, like a Workload API that hangs.
    private static final class SilentWorkloadApi extends FakeWorkloadApi {

        private final List<StreamObserver<?>> observers = new CopyOnWriteArrayList<>();
        private final Semaphore calls = new Semaphore(0);

        private void accept(StreamObserver<?> observer) {
            observers.add(observer);
            calls.release();
        }

        // Ends the calls still open, so that nothing outlives the test.
        void endCalls() {
            for (StreamObserver<?> observer : observers) {
                try {
                    observer.onError(Status.UNAVAILABLE.asRuntimeException());
                } catch (RuntimeException e) {
                    // already cancelled by the client
                }
            }
        }

        @Override
        public void fetchX509SVID(Workload.X509SVIDRequest request,
                                  StreamObserver<Workload.X509SVIDResponse> responseObserver) {
            accept(responseObserver);
        }

        @Override
        public void fetchX509Bundles(Workload.X509BundlesRequest request,
                                     StreamObserver<Workload.X509BundlesResponse> responseObserver) {
            accept(responseObserver);
        }

        @Override
        public void fetchJWTSVID(Workload.JWTSVIDRequest request,
                                 StreamObserver<Workload.JWTSVIDResponse> responseObserver) {
            accept(responseObserver);
        }

        @Override
        public void fetchJWTBundles(Workload.JWTBundlesRequest request,
                                    StreamObserver<Workload.JWTBundlesResponse> responseObserver) {
            accept(responseObserver);
        }

        @Override
        public void validateJWTSVID(Workload.ValidateJWTSVIDRequest request,
                                    StreamObserver<Workload.ValidateJWTSVIDResponse> responseObserver) {
            accept(responseObserver);
        }
    }

    // Keeps the X.509 context stream open after its first response, as an agent does, and sends another on demand.
    private static final class OpenStreamWorkloadApi extends FakeWorkloadApi {

        private final CountDownLatch cancelled = new CountDownLatch(1);
        private volatile StreamObserver<Workload.X509SVIDResponse> observer;
        private final AtomicInteger streams = new AtomicInteger();

        @Override
        public void fetchX509SVID(Workload.X509SVIDRequest request,
                                  StreamObserver<Workload.X509SVIDResponse> responseObserver) {
            ((ServerCallStreamObserver<Workload.X509SVIDResponse>) responseObserver)
                    .setOnCancelHandler(cancelled::countDown);
            observer = responseObserver;
            streams.incrementAndGet();
            super.fetchX509SVID(request, withoutCompletion(responseObserver));
        }

        void sendUpdate() {
            super.fetchX509SVID(Workload.X509SVIDRequest.getDefaultInstance(), withoutCompletion(observer));
        }
    }
}
