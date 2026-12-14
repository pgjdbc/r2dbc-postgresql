/*
 * Copyright 2026 the original author or authors.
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
import io.r2dbc.postgresql.client.Binding;
import io.r2dbc.postgresql.client.Client;
import io.r2dbc.postgresql.client.ConnectionContext;
import io.r2dbc.postgresql.client.EncodedParameter;
import io.r2dbc.postgresql.client.TransactionStatus;
import io.r2dbc.postgresql.message.backend.BackendMessage;
import io.r2dbc.postgresql.message.frontend.FrontendMessage;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.r2dbc.postgresql.message.Format.FORMAT_TEXT;
import static io.r2dbc.postgresql.util.TestByteBufAllocator.TEST;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link ExtendedFlowDelegate}.
 */
final class ExtendedFlowDelegateUnitTests {

    @Test
    void shouldNotCreateRequestAfterExchangeTermination() {

        ByteBuf value = TEST.buffer(4).writeInt(1);
        Binding binding = new Binding(1).add(0, new EncodedParameter(FORMAT_TEXT, 25, Mono.just(value)));
        AtomicReference<Publisher<FrontendMessage>> requests = new AtomicReference<>();

        Client client = mock(Client.class);
        when(client.getContext()).thenReturn(new ConnectionContext());
        when(client.getTransactionStatus()).thenReturn(TransactionStatus.IDLE);
        when(client.exchange(any(), any())).thenAnswer(invocation -> {
            requests.set(invocation.getArgument(1));
            return Flux.error(new IllegalStateException());
        });

        ConnectionResources resources = MockContext.builder().client(client).statementCache(StatementCache.fromPreparedStatementCacheQueries(client, 0)).build();

        ExtendedFlowDelegate.runQuery(resources, ExceptionFactory.INSTANCE, "SELECT $1", binding, Collections.singletonList(value), 0, new AtomicBoolean())
            .as(StepVerifier::create)
            .verifyError(IllegalStateException.class);

        assertThat(value.refCnt()).isZero();

        Flux.from(requests.get())
            .as(StepVerifier::create)
            .verifyComplete();
    }

    @Test
    void shouldRetainBindValuesBeforeExchangeTermination() {

        ByteBuf value = TEST.buffer(4).writeInt(1);
        Binding binding = new Binding(1).add(0, new EncodedParameter(FORMAT_TEXT, 25, Mono.just(value)));
        AtomicReference<Publisher<FrontendMessage>> requests = new AtomicReference<>();
        Sinks.Many<BackendMessage> responses = Sinks.many().unicast().onBackpressureBuffer();

        Client client = mock(Client.class);
        when(client.getContext()).thenReturn(new ConnectionContext());
        when(client.getTransactionStatus()).thenReturn(TransactionStatus.IDLE);
        when(client.exchange(any(), any())).thenAnswer(invocation -> {
            requests.set(invocation.getArgument(1));
            return responses.asFlux();
        });

        ConnectionResources resources = MockContext.builder().client(client).statementCache(StatementCache.fromPreparedStatementCacheQueries(client, 0)).build();

        ExtendedFlowDelegate.runQuery(resources, ExceptionFactory.INSTANCE, "SELECT $1", binding, Collections.singletonList(value), 0, new AtomicBoolean())
            .subscribe(message -> {
            }, throwable -> {
            });

        FrontendMessage request = Flux.from(requests.get()).blockFirst();
        responses.tryEmitError(new IllegalStateException());

        assertThat(request).isNotNull();
        assertThat(value.refCnt()).isOne();

        request.dispose();

        assertThat(value.refCnt()).isZero();
    }

    @Test
    void shouldReleaseBindValuesOnExchangeTerminationBeforeRequestDemand() {

        ByteBuf value = TEST.buffer(4).writeInt(1);
        Binding binding = new Binding(1).add(0, new EncodedParameter(FORMAT_TEXT, 25, Mono.just(value)));
        AtomicReference<Publisher<FrontendMessage>> requests = new AtomicReference<>();
        Sinks.Many<BackendMessage> responses = Sinks.many().unicast().onBackpressureBuffer();

        Client client = mock(Client.class);
        when(client.getContext()).thenReturn(new ConnectionContext());
        when(client.getTransactionStatus()).thenReturn(TransactionStatus.IDLE);
        when(client.exchange(any(), any())).thenAnswer(invocation -> {
            requests.set(invocation.getArgument(1));
            return responses.asFlux();
        });

        ConnectionResources resources = MockContext.builder().client(client).statementCache(StatementCache.fromPreparedStatementCacheQueries(client, 0)).build();

        ExtendedFlowDelegate.runQuery(resources, ExceptionFactory.INSTANCE, "SELECT $1", binding, Collections.singletonList(value), 0, new AtomicBoolean())
            .subscribe(message -> {
            }, throwable -> {
            });

        StepVerifier.create(Flux.from(requests.get()), 0)
            .then(() -> responses.tryEmitError(new IllegalStateException()))
            .thenCancel()
            .verify();

        assertThat(value.refCnt()).isZero();
    }

}
