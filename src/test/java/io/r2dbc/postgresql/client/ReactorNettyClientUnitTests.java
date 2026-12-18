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

package io.r2dbc.postgresql.client;

import io.netty.buffer.ByteBuf;
import io.r2dbc.postgresql.api.PostgresqlException;
import io.r2dbc.postgresql.message.frontend.Bind;
import io.r2dbc.postgresql.message.frontend.FrontendMessage;
import io.r2dbc.postgresql.message.frontend.Query;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.util.ReflectionUtils;
import org.springframework.util.StreamUtils;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.Connection;
import reactor.test.StepVerifier;

import java.io.DataInputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.time.Duration;
import java.util.Collections;

import static io.r2dbc.postgresql.message.Format.FORMAT_BINARY;
import static io.r2dbc.postgresql.util.ImWaitin.await;
import static io.r2dbc.postgresql.util.TestByteBufAllocator.TEST;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link ReactorNettyClient} using a socket.
 */
@Timeout(10)
final class ReactorNettyClientUnitTests {

    static final byte[] BACKEND_KEY_DATA = {'K', 0, 0, 0, 12, 0, 0, 0, 1, 0, 0, 0, 2};

    static final byte[] INVALID_MESSAGE = {'?', 0, 0, 0, 4};

    static final byte[] TERMINATE = {'X', 0, 0, 0, 4};

    ServerSocket server;

    ReactorNettyClient client;

    Socket socket;

    @BeforeEach
    void before() throws IOException {

        this.server = new ServerSocket(0);
        this.client = ReactorNettyClient.connect("localhost", this.server.getLocalPort()).block(Duration.ofSeconds(5));
        this.socket = this.server.accept();
        this.socket.setSoTimeout(5000);
    }

    @AfterEach
    void after() throws IOException {

        this.socket.close();
        this.server.close();
        this.client.close().block(Duration.ofSeconds(5));
    }

    @Test
    void shouldCloseChannelOnInboundError() throws Exception {

        send(INVALID_MESSAGE);

        StreamUtils.copyToByteArray(this.socket.getInputStream());
        assertThat(this.client.isConnected()).isFalse();
    }

    @Test
    void shouldCloseChannelOnInboundErrorAfterStartup() throws Exception {

        send(BACKEND_KEY_DATA);
        awaitProcessId();
        send(INVALID_MESSAGE);

        StreamUtils.copyToByteArray(this.socket.getInputStream());
        assertThat(this.client.isConnected()).isFalse();
    }

    @Test
    void shouldReportConnectionErrorAfterServerClosedConnection() throws Exception {

        this.socket.close();
        await().until(this.client::isConnected, it -> !it);

        this.client.exchange(Mono.just(new Query("SELECT 1"))).as(StepVerifier::create).expectErrorMatches(PostgresqlException::isConnectionError).verify(Duration.ofSeconds(5));
    }

    @Test
    void shouldFailExchangeAndCloseChannelOnInboundError() throws Exception {

        StepVerifier verifier = this.client.exchange(Mono.just(new Query("SELECT 1"))).as(StepVerifier::create).expectError().verifyLater();

        send(INVALID_MESSAGE);

        verifier.verify(Duration.ofSeconds(5));
        StreamUtils.copyToByteArray(this.socket.getInputStream());
        assertThat(this.client.isConnected()).isFalse();
    }

    @Test
    void shouldFailExchangeAndCloseChannelOnOutboundError() throws Exception {

        FrontendMessage failing = byteBufAllocator -> {
            throw new IllegalStateException("encode failed");
        };

        this.client.exchange(Mono.just(failing)).as(StepVerifier::create).expectError().verify(Duration.ofSeconds(5));

        StreamUtils.copyToByteArray(this.socket.getInputStream());
        assertThat(this.client.isConnected()).isFalse();
    }

    @Test
    void shouldFailExchangeOnServerClose() throws Exception {

        StepVerifier verifier = this.client.exchange(Mono.just(new Query("SELECT 1"))).as(StepVerifier::create).expectError().verifyLater();

        new DataInputStream(this.socket.getInputStream()).readFully(new byte[14]);
        this.socket.close();

        verifier.verify(Duration.ofSeconds(5));
        assertThat(this.client.isConnected()).isFalse();
    }

    @Test
    void shouldCloseChannel() throws Exception {

        this.client.close().block(Duration.ofSeconds(5));

        assertThat(StreamUtils.copyToByteArray(this.socket.getInputStream())).isEmpty();
    }

    @Test
    void shouldSendTerminateOnCloseAfterStartup() throws Exception {

        send(BACKEND_KEY_DATA);
        awaitProcessId();

        this.client.close().block(Duration.ofSeconds(5));

        assertThat(StreamUtils.copyToByteArray(this.socket.getInputStream())).isEqualTo(TERMINATE);
    }

    @Test
    void shouldReleaseBindParametersWhenMessageIsWritten() {

        ByteBuf parameter = TEST.buffer(4).writeInt(42);
        Sinks.Many<FrontendMessage> messages = Sinks.many().unicast().onBackpressureBuffer();
        Disposable exchange = this.client.exchange(message -> false, messages.asFlux()).subscribe(message -> {
        }, throwable -> {
        });

        messages.tryEmitNext(bind(parameter));

        await().until(parameter::refCnt, it -> it == 0);
        exchange.dispose();
    }

    @Test
    void shouldReleaseBindParametersWhenChannelIsInactiveBeforeMessageIsWritten() {

        Field field = ReflectionUtils.findField(ReactorNettyClient.class, "connection");
        ReflectionUtils.makeAccessible(field);
        Connection connection = (Connection) ReflectionUtils.getField(field, this.client);

        ByteBuf parameter = TEST.buffer(4).writeInt(42);
        Sinks.Many<FrontendMessage> messages = Sinks.many().unicast().onBackpressureBuffer();
        StepVerifier verifier = this.client.exchange(message -> false, messages.asFlux()).as(StepVerifier::create).expectError().verifyLater();

        connection.channel().eventLoop().execute(() -> {
            connection.channel().close();
            messages.tryEmitNext(bind(parameter));
        });

        verifier.verify(Duration.ofSeconds(5));
        await().until(parameter::refCnt, it -> it == 0);
    }

    private static Bind bind(ByteBuf parameter) {
        return new Bind("", Collections.singletonList(FORMAT_BINARY), Collections.singletonList(parameter), Collections.singletonList(FORMAT_BINARY), "");
    }

    private void send(byte[] message) throws IOException {
        this.socket.getOutputStream().write(message);
        this.socket.getOutputStream().flush();
    }

    private void awaitProcessId() throws InterruptedException {
        while (!this.client.getProcessId().isPresent()) {
            Thread.sleep(10);
        }
    }

}
