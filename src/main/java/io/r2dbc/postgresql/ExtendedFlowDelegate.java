/*
 * Copyright 2020 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.r2dbc.postgresql;

import io.netty.buffer.ByteBuf;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;
import io.r2dbc.postgresql.api.ErrorDetails;
import io.r2dbc.postgresql.client.Binding;
import io.r2dbc.postgresql.client.Client;
import io.r2dbc.postgresql.client.ExtendedQueryMessageFlow;
import io.r2dbc.postgresql.client.QueryLogger;
import io.r2dbc.postgresql.client.TransactionStatus;
import io.r2dbc.postgresql.message.backend.BackendMessage;
import io.r2dbc.postgresql.message.backend.BindComplete;
import io.r2dbc.postgresql.message.backend.CloseComplete;
import io.r2dbc.postgresql.message.backend.CommandComplete;
import io.r2dbc.postgresql.message.backend.EmptyQueryResponse;
import io.r2dbc.postgresql.message.backend.ErrorResponse;
import io.r2dbc.postgresql.message.backend.NoData;
import io.r2dbc.postgresql.message.backend.ParseComplete;
import io.r2dbc.postgresql.message.backend.PortalSuspended;
import io.r2dbc.postgresql.message.backend.ReadyForQuery;
import io.r2dbc.postgresql.message.frontend.Bind;
import io.r2dbc.postgresql.message.frontend.Close;
import io.r2dbc.postgresql.message.frontend.CompositeFrontendMessage;
import io.r2dbc.postgresql.message.frontend.Describe;
import io.r2dbc.postgresql.message.frontend.Execute;
import io.r2dbc.postgresql.message.frontend.Flush;
import io.r2dbc.postgresql.message.frontend.FrontendMessage;
import io.r2dbc.postgresql.message.frontend.Parse;
import io.r2dbc.postgresql.message.frontend.Sync;
import io.r2dbc.postgresql.util.Operators;
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Sinks;
import reactor.core.publisher.SynchronousSink;
import reactor.util.concurrent.Queues;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

import static io.r2dbc.postgresql.message.frontend.Execute.NO_LIMIT;
import static io.r2dbc.postgresql.message.frontend.ExecutionType.PORTAL;
import static io.r2dbc.postgresql.util.PredicateUtils.not;
import static io.r2dbc.postgresql.util.PredicateUtils.or;

/**
 * Utility to execute the {@code Parse/Bind/Describe/Execute/Sync} portion of the <a href="https://www.postgresql.org/docs/current/static/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY">Extended query</a>
 * message flow.
 */
class ExtendedFlowDelegate {

    static final Predicate<BackendMessage> RESULT_FRAME_FILTER = not(or(BindComplete.class::isInstance, NoData.class::isInstance));

    /**
     * Execute the {@code Parse/Bind/Describe/Execute/Sync} portion of the <a href="https://www.postgresql.org/docs/current/static/protocol-flow.html#PROTOCOL-FLOW-EXT-QUERY">Extended query</a>
     * message flow.
     *
     * @param resources  the {@link ConnectionResources} providing access to the {@link Client}
     * @param exceptionFactory    the {@link ExceptionFactory}
     * @param query      the query to execute
     * @param binding    the {@link Binding} to bind
     * @param values     the binding values
     * @param fetchSize  the fetch size to apply. Use a single {@link Execute} with fetch all if {@code fetchSize} is zero. Otherwise, perform multiple roundtrips with smaller
     *                   {@link Execute} sizes.
     * @param isCanceled whether the conversation is canceled
     * @return the messages received in response to the exchange
     */
    public static Flux<BackendMessage> runQuery(ConnectionResources resources, ExceptionFactory exceptionFactory, String query, Binding binding, List<ByteBuf> values, int fetchSize,
                                                AtomicBoolean isCanceled) {

        boolean compatibilityMode = resources.getConfiguration().isCompatibilityMode();
        Client client = resources.getClient();
        ExtendedFlowOperator operator = new ExtendedFlowOperator(query, binding, values, resources);

        Flux<BackendMessage> exchange = Flux.defer(() -> {

            if (compatibilityMode) {

                if (fetchSize == NO_LIMIT || client.getTransactionStatus() == TransactionStatus.IDLE) {
                    return fetchAll(operator, client);
                }

                return fetchCursoredWithSync(operator, client, fetchSize, isCanceled);
            }

            if (fetchSize == NO_LIMIT) {
                return fetchAll(operator, client);
            }

            return fetchCursoredWithFlush(operator, client, fetchSize, isCanceled);
        });

        exchange = exchange.doOnNext(message -> {

            if (message == ParseComplete.INSTANCE) {
                operator.hydrateStatementCache();
            }
        });

        return exchange.doOnSubscribe(it -> QueryLogger.logQuery(client.getContext(), query)).doOnDiscard(ReferenceCounted.class, ReferenceCountUtil::release).filter(RESULT_FRAME_FILTER).handle(exceptionFactory::handleErrorResponse);
    }

    /**
     * Execute the query and indicate to fetch all rows with the {@link Execute} message.
     *
     * @param operator the flow operator
     * @param client   client to use
     * @return the resulting message stream
     */
    private static Flux<BackendMessage> fetchAll(ExtendedFlowOperator operator, Client client) {

        return operator.exchange(client, operator.takeUntil(), Arrays.asList(new Execute(operator.getPortal(), NO_LIMIT), new Close(operator.getPortal(), PORTAL), Sync.INSTANCE))
            .as(Operators::discardOnCancel);
    }

    /**
     * Execute a chunked query and indicate to fetch rows in chunks with the {@link Execute} message.
     *
     * @param operator   the flow operator
     * @param client     client to use
     * @param fetchSize  fetch size per roundtrip
     * @param isCanceled whether the conversation is canceled
     * @return the resulting message stream
     */
    private static Flux<BackendMessage> fetchCursoredWithSync(ExtendedFlowOperator operator, Client client, int fetchSize, AtomicBoolean isCanceled) {

        return operator.exchange(client, it -> operator.isDone() && it instanceof ReadyForQuery, Arrays.asList(new Execute(operator.getPortal(), fetchSize), Sync.INSTANCE))
            .handle((BackendMessage message, SynchronousSink<BackendMessage> sink) -> {

                if (message instanceof CommandComplete || message instanceof EmptyQueryResponse) {
                    operator.closePortal();
                    sink.next(message);
                } else if (message instanceof CloseComplete) {
                    operator.done();
                    sink.next(message);
                } else if (message instanceof ErrorResponse) {

                    if (!operator.isClosingPortal()) {
                        operator.done();
                    }
                    sink.next(message);
                } else if (message instanceof PortalSuspended) {

                    if (isCanceled.get()) {
                        operator.closePortal();
                    } else {
                        operator.sendSync(new Execute(operator.getPortal(), fetchSize));
                    }
                } else {
                    sink.next(message);
                }
            })
            .as(flux -> Operators.discardOnCancel(flux, () -> isCanceled.set(true)));
    }

    /**
     * Execute a contiguous query and indicate to fetch rows in chunks with the {@link Execute} message. Uses {@link Flush}-based synchronization that creates a cursor. Note that flushing keeps the
     * cursor open even with implicit transactions and this method may not work with newer pgpool implementations.
     *
     * @param operator   the flow operator
     * @param client     client to use
     * @param fetchSize  fetch size per roundtrip
     * @param isCanceled whether the conversation is canceled
     * @return the resulting message stream
     */
    private static Flux<BackendMessage> fetchCursoredWithFlush(ExtendedFlowOperator operator, Client client, int fetchSize, AtomicBoolean isCanceled) {

        return operator.exchange(client, operator.takeUntil(), Arrays.asList(new Execute(operator.getPortal(), fetchSize), Flush.INSTANCE))
            .handle((BackendMessage message, SynchronousSink<BackendMessage> sink) -> {

                if (message instanceof CommandComplete || message instanceof EmptyQueryResponse) {
                    operator.sendSync(new Close(operator.getPortal(), PORTAL));
                    operator.complete();
                    sink.next(message);
                } else if (message instanceof ErrorResponse) {
                    operator.sendSync();
                    operator.complete();
                    sink.next(message);
                } else if (message instanceof PortalSuspended) {
                    if (isCanceled.get()) {
                        operator.sendSync(new Close(operator.getPortal(), PORTAL));
                        operator.complete();
                    } else {
                        operator.send(new Execute(operator.getPortal(), fetchSize), Flush.INSTANCE);
                    }
                } else {
                    sink.next(message);
                }
            })
            .as(flux -> Operators.discardOnCancel(flux, () -> isCanceled.set(true)));
    }

    private static boolean requiresReprepare(ErrorResponse errorResponse) {
        ErrorDetails details = new ErrorDetails(errorResponse.getFields());
        String code = details.getCode();

        // "prepared statement \"S_2\" does not exist"
        // INVALID_SQL_STATEMENT_NAME
        if ("26000".equals(code)) {
            return true;
        }
        // NOT_IMPLEMENTED

        if (!"0A000".equals(code)) {
            return false;
        }

        String routine = details.getRoutine().orElse(null);
        // "cached plan must not change result type"
        return "RevalidateCachedQuery".equals(routine) // 9.2+
            || "RevalidateCachedPlan".equals(routine); // <= 9.1
    }

    /**
     * Operator to encapsulate common activity around the extended flow. Subclasses {@link AtomicInteger} to capture the number of ReadyForQuery frames.
     */
    static class ExtendedFlowOperator extends AtomicInteger implements Predicate<BackendMessage> {

        private static final AtomicIntegerFieldUpdater<ExtendedFlowOperator> UPDATER = AtomicIntegerFieldUpdater.newUpdater(ExtendedFlowOperator.class, "status");

        private static final int STATUS_INITIAL = 0;

        private static final int STATUS_PREPARED = 1;

        private static final int STATUS_REQUESTED = 2;

        private static final int STATUS_CLOSING_PORTAL = 3;

        private static final int STATUS_DONE = 4;

        private static final int STATUS_CLOSED = 5;

        private final String sql;

        private final Binding binding;

        private final List<ByteBuf> values;

        private final StatementCache cache;

        private final String portal;

        private final boolean forceBinary;

        private final Sinks.Many<FrontendMessage> requests = Sinks.many().unicast().onBackpressureBuffer(Queues.<FrontendMessage>small().get());

        private volatile @Nullable String name;

        private volatile int status = STATUS_INITIAL;

        public ExtendedFlowOperator(String sql, Binding binding, List<ByteBuf> values, ConnectionResources resources) {
            this(sql, binding, values, resources.getStatementCache(), resources.getPortalNameSupplier().get(), resources.getConfiguration().isForceBinary());
        }

        private ExtendedFlowOperator(String sql, Binding binding, List<ByteBuf> values, StatementCache cache, String portal, boolean forceBinary) {
            this.sql = sql;
            this.binding = binding;
            this.values = values;
            this.cache = cache;
            this.portal = portal;
            this.forceBinary = forceBinary;
        }

        public String getPortal() {
            return this.portal;
        }

        public Flux<BackendMessage> exchange(Client client, Predicate<BackendMessage> takeUntil, List<FrontendMessage.DirectEncoder> tail) {

            Flux<FrontendMessage> initialRequest = Flux.generate(sink -> {

                if (UPDATER.compareAndSet(this, STATUS_PREPARED, STATUS_REQUESTED)) {
                    try {
                        sink.next(new CompositeFrontendMessage(createMessages(tail)));
                    } finally {
                        this.values.forEach(ReferenceCountUtil::release);
                    }
                }

                sink.complete();
            });

            return client.exchange(takeUntil, initialRequest.concatWith(this.requests.asFlux()))
                .doFirst(this::prepare)
                .handle(handleReprepare(tail))
                .doFinally(ignore -> close());
        }

        /**
         * Send one or multiple messages.
         */
        public void send(FrontendMessage... messages) {
            for (FrontendMessage message : messages) {
                this.requests.emitNext(message, Sinks.EmitFailureHandler.FAIL_FAST);
            }
        }

        /**
         * Send one or multiple messages followed by {@link Sync}.
         */
        public void sendSync(FrontendMessage... messages) {
            send(messages);
            this.requests.emitNext(Sync.INSTANCE, Sinks.EmitFailureHandler.FAIL_FAST);
        }

        public void complete() {
            this.requests.emitComplete(Sinks.EmitFailureHandler.FAIL_FAST);
        }

        public void closePortal() {
            UPDATER.set(this, STATUS_CLOSING_PORTAL);
            sendSync(new Close(this.portal, PORTAL));
            complete();
        }

        public void done() {
            UPDATER.set(this, STATUS_DONE);
            complete();
        }

        public boolean isClosingPortal() {
            return this.status == STATUS_CLOSING_PORTAL;
        }

        public boolean isDone() {
            return this.status == STATUS_DONE;
        }

        private void prepare() {
            this.values.forEach(ByteBuf::retain);
            UPDATER.set(this, STATUS_PREPARED);
        }

        private void close() {

            complete();

            if (UPDATER.getAndSet(this, STATUS_CLOSED) == STATUS_PREPARED) {
                this.values.forEach(ReferenceCountUtil::release);
            }

            this.values.forEach(ReferenceCountUtil::release);
        }

        private BiConsumer<BackendMessage, SynchronousSink<BackendMessage>> handleReprepare(List<FrontendMessage.DirectEncoder> tail) {
            AtomicBoolean reprepared = new AtomicBoolean();

            return (message, sink) -> {

                if (message instanceof ErrorResponse && requiresReprepare((ErrorResponse) message)) {

                    evictCachedStatement();

                    if (reprepared.compareAndSet(false, true)) {

                        List<FrontendMessage.DirectEncoder> messages = createMessages(tail);
                        if (!messages.contains(Sync.INSTANCE)) {
                            messages.add(0, Sync.INSTANCE);
                        }
                        send(new CompositeFrontendMessage(messages));

                        return;
                    }
                }

                sink.next(message);
            };
        }

        public void evictCachedStatement() {
            synchronized (this) {
                this.name = null;
            }
            this.cache.evict(this.sql);
        }

        public void hydrateStatementCache() {
            this.cache.put(this.binding, this.sql, getStatementName());
        }

        public Predicate<BackendMessage> takeUntil() {
            return this;
        }

        @Override
        public boolean test(BackendMessage backendMessage) {
            if (backendMessage instanceof ReadyForQuery) {
                return decrementAndGet() <= 0;
            }

            return false;
        }

        private boolean isPrepareRequired() {
            return this.cache.requiresPrepare(this.binding, this.sql);
        }

        public String getStatementName() {
            synchronized (this) {

                if (this.name == null) {
                    this.name = this.cache.getName(this.binding, this.sql);
                }
                return this.name;
            }
        }

        private List<FrontendMessage.DirectEncoder> createMessages(Collection<FrontendMessage.DirectEncoder> tail) {
            incrementAndGet();
            List<FrontendMessage.DirectEncoder> messagesToSend = new ArrayList<>(6);

            if (isPrepareRequired()) {
                messagesToSend.add(new Parse(getStatementName(), this.binding.getParameterTypes(), this.sql));
            }

            for (ByteBuf value : this.values) {
                value.readerIndex(0);
                value.touch("ExtendedFlowOperator").retain();
            }

            Bind bind = new Bind(this.portal, this.binding.getParameterFormats(), this.values, ExtendedQueryMessageFlow.resultFormat(this.forceBinary), getStatementName());

            messagesToSend.add(bind);
            messagesToSend.add(new Describe(this.portal, PORTAL));
            messagesToSend.addAll(tail);

            return messagesToSend;
        }

    }

}
