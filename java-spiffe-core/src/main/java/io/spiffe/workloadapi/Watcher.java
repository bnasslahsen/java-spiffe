package io.spiffe.workloadapi;

/**
 * Watches updates of type T.
 *
 * @param <T> is the type of the updates.
 */
public interface Watcher<T> {

    /**
     * Method called in case of success getting an update.
     * @param update the instance of type T
     */
    void onUpdate(final T update);

    /**
     * Method called in case there is an error watching for updates.
     * @param e the throwable exception that was caught
     */
    void onError(final Throwable e);

    /**
     * Method called when the watch failed with an error that is retried, before the retry is scheduled.
     * <p>
     * The watch is still active: unlike {@link #onError(Throwable)}, this method does not mean that an update was
     * rejected or that the watch ended. It is called for each attempt that is retried, including the ones whose
     * error is not reported to {@code onError}, such as {@code PERMISSION_DENIED} before the first update or
     * {@code UNAVAILABLE} while the Workload API is not reachable. A {@code PERMISSION_DENIED} that is reported to
     * {@code onError}, after an update, is passed to this method afterwards. A stream that the server completes is
     * retried too, and the error is then an {@link java.io.EOFException}. If the retry cannot be scheduled, for
     * example because the retry policy allows no more retries or the client was closed, {@code onError} is called
     * next with the terminal error.
     * <p>
     * It is called on the thread that delivers the watch's events, as {@code onUpdate} and {@code onError} are,
     * and should return quickly. An exception thrown by this method is logged and does not stop the retry.
     * <p>
     * The default implementation does nothing.
     *
     * @param error the error that ended the attempt, usually a gRPC {@code StatusRuntimeException}
     */
    default void onRetry(final Throwable error) {
    }
}
