/*
 * Copyright 2017 the original author or authors.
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

package io.r2dbc.postgresql.util;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.EmptyByteBuf;
import io.netty.buffer.Unpooled;
import org.reactivestreams.Publisher;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static io.netty.util.CharsetUtil.UTF_8;

/**
 * Utilities for working with {@link ByteBuf}s.
 */
public final class ByteBufUtils {

    private ByteBufUtils() {
    }

    /**
     * Decode a {@link ByteBuf} into a {@link String}.
     *
     * @param byteBuf the {@link ByteBuf} to decode
     * @return the {@link String} decoded from the {@link ByteBuf}
     * @throws IllegalArgumentException if {@code byteBuf} is {@code null}
     */
    public static String decode(ByteBuf byteBuf) {
        Assert.requireNonNull(byteBuf, "byteBuf must not be null");

        return byteBuf.readCharSequence(byteBuf.readableBytes(), UTF_8).toString();
    }

    /**
     * Encode a {@link CharSequence} into a {@link ByteBuf}.
     * <p>This method releases the buffer on error to avoid memory leaks from here.
     *
     * @param byteBufAllocator the {@link ByteBufAllocator} to use to create a buffer
     * @param s                the {@link CharSequence} to encode
     * @return the {@link ByteBuf} with the {@link CharSequence} encoded within it
     * @throws IllegalArgumentException if {@code byteBufAllocator} or {@code s} is {@code null}
     */
    public static ByteBuf encode(ByteBufAllocator byteBufAllocator, CharSequence s) {
        Assert.requireNonNull(byteBufAllocator, "byteBufAllocator must not be null");
        Assert.requireNonNull(s, "s must not be null");

        return encode(byteBufAllocator, buffer -> buffer.writeCharSequence(s, UTF_8));
    }

    /**
     * Allocate a new {@link ByteBuf} and apply the encoding {@code writer}.
     * <p>This method releases the buffer on error to avoid memory leaks from here.
     *
     * @param allocator the {@link ByteBufAllocator} to use to create a buffer
     * @param writer    the {@link Consumer writer} that writes its content to the newly allocated buffer
     * @return the {@link ByteBuf} with the {@link Consumer writer} applied
     * @throws NullPointerException if {@code allocator} or {@code writer} is {@code null}
     * @since 1.1.4
     */
    public static ByteBuf encode(ByteBufAllocator allocator, Consumer<? super ByteBuf> writer) {
        return encode(allocator::buffer, writer);
    }

    /**
     * Obtain a buffer and release it if the writer fails.
     *
     * @param bufferSupplier supplies a newly allocated buffer
     * @param writer         writes the encoded content
     * @return the encoded buffer
     * @throws NullPointerException if either argument is {@code null}
     * @since 1.1.4
     */
    public static ByteBuf encode(Supplier<? extends ByteBuf> bufferSupplier, Consumer<? super ByteBuf> writer) {
        ByteBuf buffer = bufferSupplier.get();
        try {
            writer.accept(buffer);
            return buffer;
        } catch (Throwable failure) {
            buffer.release();
            throw failure;
        }
    }

    /**
     * Aggregate buffers emitted by the given {@link Publisher} into a single {@link ByteBuf}, taking ownership of the emitted buffers. A {@link Mono} source emits at most one
     * buffer and is passed through without aggregation machinery. Other sources are aggregated into a {@link CompositeByteBuf}. An empty source yields a zero-length
     * buffer.
     *
     * @param buffers   the {@link Publisher} of {@link ByteBuf}s to combine
     * @param allocator the {@link ByteBufAllocator} to use if a buffer needs to be allocated
     * @return the combined {@link ByteBuf}, never {@link Unpooled#EMPTY_BUFFER} as callers use that instance as a SQL NULL sentinel
     * @throws IllegalArgumentException if {@code buffers} or {@code allocator} is {@code null}
     */
    @SuppressWarnings("unchecked")
    public static Mono<ByteBuf> aggregate(Publisher<? extends ByteBuf> buffers, ByteBufAllocator allocator) {
        Assert.requireNonNull(buffers, "buffers must not be null");
        Assert.requireNonNull(allocator, "allocator must not be null");

        if (buffers instanceof Mono) {
            // Bind.encode treats Unpooled.EMPTY_BUFFER (by identity) as SQL NULL.
            // To avoid false NULL treatment, an empty parameter, must be a distinct zero-length buffer.
            return ((Mono<ByteBuf>) buffers)
                .defaultIfEmpty(Unpooled.EMPTY_BUFFER)
                .map(buffer -> buffer == Unpooled.EMPTY_BUFFER ? new EmptyByteBuf(allocator) : buffer);
        }

        return Flux.from(buffers).collectList().map(it -> {
            if (it.isEmpty()) {
                return new EmptyByteBuf(allocator);
            }
            return allocator.compositeBuffer(it.size()).addComponents(true, (List<ByteBuf>) it);
        });
    }

}
