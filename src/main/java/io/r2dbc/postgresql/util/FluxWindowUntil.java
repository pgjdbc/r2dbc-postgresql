package io.r2dbc.postgresql.util;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxOperator;
import reactor.core.publisher.Operators;
import reactor.util.concurrent.Queues;
import reactor.util.context.Context;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Predicate;

/**
 * Local copy of Reactor's {@code FluxWindowUntil} that we keep until dropped cancellations are sorted out.
 * <p>
 * Cut a sequence into non-overlapping windows where each window ends with the element that matches a {@link Predicate}. Derived from Reactor's {@code FluxWindowPredicate} in
 * {@code UNTIL} mode, without operator fusion. Elements that are bound for a cancelled window are discarded exactly once, including elements that race with the cancellation.
 *
 * @param <T> the source and window value type
 * @see Flux#windowUntil(Predicate)
 */
final class FluxWindowUntil<T> extends FluxOperator<T, Flux<T>> {

    private final Predicate<? super T> predicate;

    private final int prefetch;

    FluxWindowUntil(Flux<? extends T> source, Predicate<? super T> predicate, int prefetch) {
        super(source);
        if (prefetch <= 0) {
            throw new IllegalArgumentException("prefetch > 0 required but it was " + prefetch);
        }
        this.predicate = Objects.requireNonNull(predicate, "predicate");
        this.prefetch = prefetch;
    }

    @Override
    public void subscribe(CoreSubscriber<? super Flux<T>> actual) {
        this.source.subscribe(new WindowUntilMain<>(actual, this.prefetch, this.predicate));
    }

    @Override
    public int getPrefetch() {
        return this.prefetch;
    }

    static final class WindowUntilMain<T> implements CoreSubscriber<T>, Subscription {

        final CoreSubscriber<? super Flux<T>> actual;

        final Context ctx;

        final Predicate<? super T> predicate;

        final int prefetch;

        final Queue<WindowFlux<T>> queue;

        @Nullable WindowFlux<T> window;

        volatile int wip;

        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<WindowUntilMain> WIP = AtomicIntegerFieldUpdater.newUpdater(WindowUntilMain.class, "wip");

        volatile long requested;

        @SuppressWarnings("rawtypes")
        static final AtomicLongFieldUpdater<WindowUntilMain> REQUESTED = AtomicLongFieldUpdater.newUpdater(WindowUntilMain.class, "requested");

        volatile boolean done;

        volatile @Nullable Throwable error;

        @SuppressWarnings("rawtypes")
        static final AtomicReferenceFieldUpdater<WindowUntilMain, @Nullable Throwable> ERROR = AtomicReferenceFieldUpdater.newUpdater(WindowUntilMain.class, Throwable.class, "error");

        volatile int cancelled;

        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<WindowUntilMain> CANCELLED = AtomicIntegerFieldUpdater.newUpdater(WindowUntilMain.class, "cancelled");

        volatile int windowCount;

        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<WindowUntilMain> WINDOW_COUNT = AtomicIntegerFieldUpdater.newUpdater(WindowUntilMain.class, "windowCount");

        @SuppressWarnings("NotNullFieldNotInitialized")
        Subscription s;

        WindowUntilMain(CoreSubscriber<? super Flux<T>> actual, int prefetch, Predicate<? super T> predicate) {
            this.actual = actual;
            this.ctx = actual.currentContext();
            this.queue = Queues.<WindowFlux<T>>unbounded(prefetch).get();
            this.prefetch = prefetch;
            this.predicate = predicate;
            WINDOW_COUNT.lazySet(this, 2);
            initializeWindow();
        }

        @Override
        public Context currentContext() {
            return this.actual.currentContext();
        }

        @Override
        public void onSubscribe(Subscription s) {
            if (Operators.validate(this.s, s)) {
                this.s = s;
                this.actual.onSubscribe(this);
                if (this.cancelled == 0) {
                    s.request(this.prefetch == Integer.MAX_VALUE ? Long.MAX_VALUE : this.prefetch);
                }
            }
        }

        void initializeWindow() {
            this.window = new WindowFlux<>(Queues.<T>unbounded(this.prefetch).get(), this);
        }

        void newWindowDeferred() {
            if (this.cancelled == 0) {
                WINDOW_COUNT.getAndIncrement(this);
                this.window = new WindowFlux<>(Queues.<T>unbounded(this.prefetch).get(), this);
            }
        }

        @Override
        public void onNext(T t) {
            if (this.done) {
                Operators.onNextDropped(t, this.ctx);
                return;
            }
            WindowFlux<T> g = this.window;

            assert g != null : "window should not be null in onNext";

            boolean match;
            try {
                match = this.predicate.test(t);
            } catch (Throwable e) {
                onError(Operators.onOperatorError(this.s, e, t, this.ctx));
                return;
            }

            if (!handleDeferredWindow(g, t)) {
                return;
            }
            drain();

            if (match) {
                if (g.cancelled) {
                    Operators.onDiscard(t, this.ctx);
                    this.s.request(1);
                } else {
                    g.onNext(t);
                }
                g.onComplete();
                newWindowDeferred();
                this.s.request(1);
            } else if (g.cancelled) {
                Operators.onDiscard(t, this.ctx);
                this.s.request(1);
            } else {
                g.onNext(t);
            }
        }

        boolean handleDeferredWindow(WindowFlux<T> window, T signal) {
            if (window.deferred) {
                window.deferred = false;
                if (!this.queue.offer(window)) {
                    onError(Operators.onOperatorError(this, Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL), signal, this.ctx));
                    return false;
                }
            }
            return true;
        }

        @Override
        public void onError(Throwable t) {
            if (Exceptions.addThrowable(ERROR, this, t)) {
                this.done = true;
                drain();
            } else {
                Operators.onErrorDropped(t, this.ctx);
            }
        }

        @Override
        public void onComplete() {
            if (this.done) {
                return;
            }

            WindowFlux<T> g = this.window;
            if (g != null) {
                g.onComplete();
            }
            this.window = null;
            this.done = true;
            WINDOW_COUNT.decrementAndGet(this);
            drain();
        }

        void signalAsyncError() {
            Throwable e = Exceptions.terminate(ERROR, this);
            assert e != null;
            this.windowCount = 0;
            WindowFlux<T> g = this.window;
            if (g != null) {
                g.onError(Exceptions.wrapSource(e));
            }
            this.actual.onError(e);
            this.window = null;
        }

        @Override
        public void request(long n) {
            if (Operators.validate(n)) {
                Operators.addCap(REQUESTED, this, n);
                drain();
            }
        }

        @Override
        public void cancel() {
            if (CANCELLED.compareAndSet(this, 0, 1)) {
                if (WINDOW_COUNT.decrementAndGet(this) == 0) {
                    this.s.cancel();
                } else if (WIP.getAndIncrement(this) == 0) {
                    WindowFlux<T> g;
                    WindowFlux<T> w = this.window;
                    while ((g = this.queue.poll()) != null) {
                        g.cancel();
                    }
                    if (w != null && w.deferred) {
                        w.cancel();
                    }

                    if (WIP.decrementAndGet(this) == 0) {
                        if (!this.done && WINDOW_COUNT.get(this) == 0) {
                            this.s.cancel();
                        } else {
                            CANCELLED.set(this, 2);
                        }
                        return;
                    }

                    CANCELLED.set(this, 2);

                    drainLoop();
                }
            } else if (CANCELLED.get(this) == 2) {
                if (WINDOW_COUNT.get(this) == 0) {
                    this.s.cancel();
                }
            }
        }

        void groupTerminated() {
            if (this.windowCount == 0) {
                return;
            }
            this.window = null;
            if (WINDOW_COUNT.decrementAndGet(this) == 0) {
                this.s.cancel();
            }
        }

        void drain() {
            if (WIP.getAndIncrement(this) != 0) {
                return;
            }

            drainLoop();
        }

        void drainLoop() {

            int missed = 1;

            CoreSubscriber<? super Flux<T>> a = this.actual;
            Queue<WindowFlux<T>> q = this.queue;

            for (; ; ) {

                long r = this.requested;
                long e = 0L;

                while (e != r) {
                    boolean d = this.done;
                    WindowFlux<T> v = q.poll();
                    boolean empty = v == null;

                    if (checkTerminated(d, empty, a, q)) {
                        return;
                    }

                    if (empty) {
                        break;
                    }

                    a.onNext(v);

                    e++;
                }

                if (e == r) {
                    if (checkTerminated(this.done, q.isEmpty(), a, q)) {
                        return;
                    }
                }

                if (e != 0L) {

                    this.s.request(e);

                    if (r != Long.MAX_VALUE) {
                        REQUESTED.addAndGet(this, -e);
                    }
                }

                missed = WIP.addAndGet(this, -missed);
                if (missed == 0) {
                    break;
                }
            }
        }

        boolean checkTerminated(boolean d, boolean empty, CoreSubscriber<?> a, Queue<WindowFlux<T>> q) {

            if (this.cancelled != 0) {
                q.clear();
                return true;
            }
            if (d) {
                Throwable e = this.error;
                if (e != null && e != Exceptions.TERMINATED) {
                    this.queue.clear();
                    signalAsyncError();
                    return true;
                } else if (empty) {
                    a.onComplete();
                    return true;
                }
            }

            return false;
        }

    }

    static final class WindowFlux<T> extends Flux<T> implements Subscription {

        final Queue<T> queue;

        volatile @Nullable WindowUntilMain<T> parent;

        @SuppressWarnings("rawtypes")
        static final AtomicReferenceFieldUpdater<WindowFlux, @Nullable WindowUntilMain> PARENT = AtomicReferenceFieldUpdater.newUpdater(WindowFlux.class, WindowUntilMain.class, "parent");

        volatile boolean done;

        @Nullable Throwable error;

        volatile @Nullable CoreSubscriber<? super T> actual;

        @SuppressWarnings("rawtypes")
        static final AtomicReferenceFieldUpdater<WindowFlux, CoreSubscriber> ACTUAL = AtomicReferenceFieldUpdater.newUpdater(WindowFlux.class, CoreSubscriber.class, "actual");

        volatile Context ctx = Context.empty();

        volatile boolean cancelled;

        volatile int once;

        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<WindowFlux> ONCE = AtomicIntegerFieldUpdater.newUpdater(WindowFlux.class, "once");

        volatile int wip;

        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<WindowFlux> WIP = AtomicIntegerFieldUpdater.newUpdater(WindowFlux.class, "wip");

        volatile long requested;

        @SuppressWarnings("rawtypes")
        static final AtomicLongFieldUpdater<WindowFlux> REQUESTED = AtomicLongFieldUpdater.newUpdater(WindowFlux.class, "requested");

        boolean deferred;

        WindowFlux(Queue<T> queue, WindowUntilMain<T> parent) {
            this.queue = queue;
            this.parent = parent;
            this.ctx = parent.ctx;
            this.deferred = true;
        }

        void propagateTerminate() {
            WindowUntilMain<T> r = this.parent;
            if (r != null && PARENT.compareAndSet(this, r, null)) {
                r.groupTerminated();
            }
        }

        void drainRegular(CoreSubscriber<? super T> a) {
            int missed = 1;

            final Queue<T> q = this.queue;

            for (; ; ) {

                long r = this.requested;
                long e = 0L;

                while (r != e) {
                    boolean d = this.done;

                    T t = q.poll();
                    boolean empty = t == null;

                    if (checkTerminated(d, empty, a, t)) {
                        if (this.cancelled) {
                            discardLoop(missed);
                        }
                        return;
                    }

                    if (empty) {
                        break;
                    }

                    a.onNext(t);

                    e++;
                }

                if (r == e) {
                    if (checkTerminated(this.done, q.isEmpty(), a, null)) {
                        if (this.cancelled) {
                            discardLoop(missed);
                        }
                        return;
                    }
                }

                if (e != 0) {
                    WindowUntilMain<T> main = this.parent;
                    if (main != null) {
                        main.s.request(e);
                    }
                    if (r != Long.MAX_VALUE) {
                        REQUESTED.addAndGet(this, -e);
                    }
                }

                missed = WIP.addAndGet(this, -missed);
                if (missed == 0) {
                    break;
                }
            }
        }

        void drain() {
            CoreSubscriber<? super T> a = this.actual;
            if (a != null || this.cancelled) {
                if (WIP.getAndIncrement(this) != 0) {
                    return;
                }

                if (this.cancelled || a == null) {
                    discardLoop(1);
                } else {
                    drainRegular(a);
                }
            }
        }

        void discardLoop(int missed) {
            for (; ; ) {
                Operators.onDiscardQueueWithClear(this.queue, this.ctx, null);
                missed = WIP.addAndGet(this, -missed);
                if (missed == 0) {
                    return;
                }
            }
        }

        boolean checkTerminated(boolean d, boolean empty, CoreSubscriber<? super T> a, @Nullable T t) {
            if (this.cancelled) {
                Operators.onDiscard(t, this.ctx);
                this.actual = null;
                return true;
            }
            if (d && empty) {
                Throwable e = this.error;
                this.ctx = Context.empty();
                this.actual = null;
                if (e != null) {
                    a.onError(e);
                } else {
                    a.onComplete();
                }
                return true;
            }

            return false;
        }

        void onNext(T t) {
            if (!this.queue.offer(t)) {
                onError(Operators.onOperatorError(this, Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL), t, this.ctx));
                return;
            }
            drain();
        }

        void onError(Throwable t) {
            this.error = t;
            this.done = true;

            propagateTerminate();

            drain();
        }

        void onComplete() {
            this.done = true;
            propagateTerminate();

            drain();
        }

        @Override
        public void subscribe(CoreSubscriber<? super T> actual) {
            if (this.once == 0 && ONCE.compareAndSet(this, 0, 1)) {
                actual.onSubscribe(this);
                ACTUAL.lazySet(this, actual);
                this.ctx = actual.currentContext();
                drain();
            } else {
                actual.onError(new IllegalStateException("This processor allows only a single Subscriber"));
            }
        }

        @Override
        public void request(long n) {
            if (Operators.validate(n)) {
                Operators.addCap(REQUESTED, this, n);
                drain();
            }
        }

        @Override
        public void cancel() {
            if (this.cancelled) {
                return;
            }
            this.cancelled = true;

            WindowUntilMain<T> r = this.parent;
            if (r != null && PARENT.compareAndSet(this, r, null)) {

                if (WindowUntilMain.WINDOW_COUNT.decrementAndGet(r) == 0) {
                    r.cancel();
                } else {
                    r.s.request(1);
                }
            }

            if (WIP.getAndIncrement(this) == 0) {
                discardLoop(1);
            }
        }

    }

}
