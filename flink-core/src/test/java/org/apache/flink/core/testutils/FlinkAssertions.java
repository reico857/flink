package org.apache.flink.core.testutils;

import org.assertj.core.api.AbstractObjectAssert;
import org.assertj.core.api.AbstractThrowableAssert;

import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

public final class FlinkAssertions {

    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);

    private FlinkAssertions() {}

    public static <T> CompletableFutureAssert<T> assertThatFuture(CompletableFuture<T> future) {
        return new CompletableFutureAssert<>(future, DEFAULT_TIMEOUT);
    }

    public static <T> CompletableFutureAssert<T> assertThatFuture(
            CompletableFuture<T> future, Duration timeout) {
        return new CompletableFutureAssert<>(future, timeout);
    }

    public static class CompletableFutureAssert<T> {
        private final CompletableFuture<T> future;
        private final Duration timeout;

        CompletableFutureAssert(CompletableFuture<T> future, Duration timeout) {
            this.future = future;
            this.timeout = timeout;
        }

        @SuppressWarnings("unchecked")
        public <A extends AbstractThrowableAssert<A, Throwable>>
                AbstractThrowableAssert<?, Throwable> eventuallyFailsWith(
                        Class<? extends Throwable> exceptionClass) {
            try {
                T result = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                throw new AssertionError(
                        "Future completed successfully with value \""
                                + result
                                + "\"; expected failure with "
                                + exceptionClass.getSimpleName());
            } catch (ExecutionException e) {
                if (exceptionClass.isAssignableFrom(e.getClass())) {
                    return assertThat(e);
                }
                if (exceptionClass.isAssignableFrom(e.getCause().getClass())) {
                    return assertThat(e.getCause());
                }
                throw new AssertionError(
                        "Future failed with unexpected cause: "
                                + e.getCause().getClass().getSimpleName()
                                + "; expected: "
                                + exceptionClass.getSimpleName(),
                        e.getCause());
            } catch (CancellationException e) {
                if (exceptionClass.isAssignableFrom(e.getClass())) {
                    return assertThat(e);
                }
                throw new AssertionError(
                        "Future was cancelled; expected failure with "
                                + exceptionClass.getSimpleName());
            } catch (TimeoutException e) {
                fail("Future timed out after %d ms", timeout.toMillis());
                return null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("Interrupted while waiting for future");
                return null;
            }
        }

        public AbstractObjectAssert<?, T> eventuallySucceeds() {
            try {
                T result = future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
                return assertThat(result);
            } catch (ExecutionException e) {
                throw new AssertionError(
                        "Future failed unexpectedly with: " + e.getCause().getMessage(),
                        e.getCause());
            } catch (CancellationException e) {
                throw new AssertionError("Future was cancelled unexpectedly");
            } catch (TimeoutException e) {
                throw new AssertionError(
                        "Future timed out after " + timeout.toMillis() + " ms");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while waiting for future", e);
            }
        }
    }
}