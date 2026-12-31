package io.spiffe.workloadapi;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.GrpcCleanupRule;
import io.spiffe.exception.JwtSourceException;
import io.spiffe.exception.X509SourceException;
import io.spiffe.workloadapi.grpc.Workload;
import io.spiffe.workloadapi.retry.ExponentialBackoffPolicy;
import org.junit.Rule;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

// Errors that are retried are passed to Watcher.onRetry, and sources report the last one when they time out.
class DefaultWorkloadApiClientOnRetryTest {

    private static final String NO_IDENTITY_ISSUED = "PERMISSION_DENIED: no identity issued";

    @Rule
    public final GrpcCleanupRule grpcCleanup = new GrpcCleanupRule();

    private final DeniedWorkloadApi fakeWorkloadApi = new DeniedWorkloadApi();
    private DefaultWorkloadApiClient workloadApiClient;

    @AfterEach
    void tearDown() {
        if (workloadApiClient != null) {
            workloadApiClient.close();
        }
    }

    @Test
    void retriedPermissionDeniedIsPassedToOnRetryAndNotToOnError() throws Exception {
        // One retry is allowed: the first denial is retried, the second one ends the watch.
        workloadApiClient = WorkloadApiClientTestUtil.create(fakeWorkloadApi, grpcCleanup, fastRetries(1));
        CountDownLatch ended = new CountDownLatch(3);
        List<String> x509ContextEvents = new CopyOnWriteArrayList<>();
        List<String> x509BundleEvents = new CopyOnWriteArrayList<>();
        List<String> jwtBundleEvents = new CopyOnWriteArrayList<>();

        workloadApiClient.watchX509Context(recordingWatcher(ended, x509ContextEvents));
        workloadApiClient.watchX509Bundles(recordingWatcher(ended, x509BundleEvents));
        workloadApiClient.watchJwtBundles(recordingWatcher(ended, jwtBundleEvents));

        assertTrue(ended.await(5, TimeUnit.SECONDS), "timed out waiting for the watches to end");
        List<String> expected = Arrays.asList("retry: " + NO_IDENTITY_ISSUED, "error");
        assertEquals(expected, x509ContextEvents);
        assertEquals(expected, x509BundleEvents);
        assertEquals(expected, jwtBundleEvents);
    }

    @Test
    void exceptionFromOnRetryDoesNotStopTheRetry() throws Exception {
        workloadApiClient = WorkloadApiClientTestUtil.create(fakeWorkloadApi, grpcCleanup, fastRetries(1));
        CountDownLatch ended = new CountDownLatch(1);
        AtomicInteger retries = new AtomicInteger();

        workloadApiClient.watchX509Context(new Watcher<X509Context>() {
            @Override
            public void onUpdate(X509Context update) {
            }

            @Override
            public void onError(Throwable error) {
                ended.countDown();
            }

            @Override
            public void onRetry(Throwable error) {
                retries.incrementAndGet();
                throw new IllegalStateException("thrown by the test");
            }
        });

        assertTrue(ended.await(5, TimeUnit.SECONDS), "timed out waiting for the watch to end");
        assertEquals(1, retries.get());
        assertEquals(2, fakeWorkloadApi.x509ContextRequests.get());
    }

    @Test
    void x509SourceTimeoutReportsTheLastRetriedError() throws Exception {
        workloadApiClient = WorkloadApiClientTestUtil.create(fakeWorkloadApi, grpcCleanup, fastRetries(0));
        DefaultX509Source.X509SourceOptions options = DefaultX509Source.X509SourceOptions.builder()
                .workloadApiClient(workloadApiClient)
                .initTimeout(Duration.ofMillis(300))
                .build();

        X509SourceException e = assertThrows(X509SourceException.class, () -> DefaultX509Source.newSource(options));

        assertLastErrorReported(e, "Timeout waiting for X.509 Context update");
    }

    @Test
    void jwtSourceTimeoutReportsTheLastRetriedError() throws Exception {
        workloadApiClient = WorkloadApiClientTestUtil.create(fakeWorkloadApi, grpcCleanup, fastRetries(0));
        JwtSourceOptions options = JwtSourceOptions.builder()
                .workloadApiClient(workloadApiClient)
                .initTimeout(Duration.ofMillis(300))
                .build();

        JwtSourceException e = assertThrows(JwtSourceException.class, () -> DefaultJwtSource.newSource(options));

        assertLastErrorReported(e, "Timeout waiting for JWT bundles update");
    }

    @Test
    void cachedJwtSourceTimeoutReportsTheLastRetriedError() throws Exception {
        workloadApiClient = WorkloadApiClientTestUtil.create(fakeWorkloadApi, grpcCleanup, fastRetries(0));
        JwtSourceOptions options = JwtSourceOptions.builder()
                .workloadApiClient(workloadApiClient)
                .initTimeout(Duration.ofMillis(300))
                .build();

        JwtSourceException e = assertThrows(JwtSourceException.class, () -> CachedJwtSource.newSource(options));

        assertLastErrorReported(e, "Timeout waiting for JWT bundles update");
    }

    private static void assertLastErrorReported(Exception e, String timeoutMessage) {
        TimeoutException timeout = assertInstanceOf(TimeoutException.class, e.getCause());
        assertEquals(timeoutMessage + "; last error: " + NO_IDENTITY_ISSUED, timeout.getMessage());
        StatusRuntimeException cause = assertInstanceOf(StatusRuntimeException.class, timeout.getCause());
        assertEquals(Status.Code.PERMISSION_DENIED, cause.getStatus().getCode());
    }

    // maxRetries 0 means unlimited retries.
    private static ExponentialBackoffPolicy fastRetries(int maxRetries) {
        return ExponentialBackoffPolicy.builder()
                .initialDelay(Duration.ofMillis(10))
                .maxDelay(Duration.ofMillis(10))
                .maxRetries(maxRetries)
                .build();
    }

    private static <T> Watcher<T> recordingWatcher(CountDownLatch ended, List<String> events) {
        return new Watcher<T>() {
            @Override
            public void onUpdate(T update) {
                events.add("update");
            }

            @Override
            public void onError(Throwable error) {
                events.add("error");
                ended.countDown();
            }

            @Override
            public void onRetry(Throwable error) {
                events.add("retry: " + error.getMessage());
            }
        };
    }

    // Denies every watch, as the SPIRE agent does for a workload that has no registration entry.
    private static final class DeniedWorkloadApi extends FakeWorkloadApi {

        private final AtomicInteger x509ContextRequests = new AtomicInteger();

        @Override
        public void fetchX509SVID(Workload.X509SVIDRequest request,
                                  StreamObserver<Workload.X509SVIDResponse> responseObserver) {
            x509ContextRequests.incrementAndGet();
            responseObserver.onError(noIdentityIssued());
        }

        @Override
        public void fetchX509Bundles(Workload.X509BundlesRequest request,
                                     StreamObserver<Workload.X509BundlesResponse> responseObserver) {
            responseObserver.onError(noIdentityIssued());
        }

        @Override
        public void fetchJWTBundles(Workload.JWTBundlesRequest request,
                                    StreamObserver<Workload.JWTBundlesResponse> responseObserver) {
            responseObserver.onError(noIdentityIssued());
        }

        private static StatusRuntimeException noIdentityIssued() {
            return Status.PERMISSION_DENIED.withDescription("no identity issued").asRuntimeException();
        }
    }
}
