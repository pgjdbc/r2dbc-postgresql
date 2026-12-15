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

package io.r2dbc.postgresql.util;

import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link FluxWindowUntil}.
 */
final class FluxWindowUntilUnitTests {

    @Test
    void shouldDiscardElementsOfUnsubscribedWindowOnCancel() {

        List<Object> discarded = new ArrayList<>();

        Operators.windowUntil(Flux.just(1, 2).concatWith(Flux.never()), it -> false)
            .doOnDiscard(Integer.class, discarded::add)
            .subscribeWith(new BaseSubscriber<Flux<Integer>>() {

                @Override
                protected void hookOnSubscribe(Subscription subscription) {
                }

            })
            .dispose();

        assertThat(discarded).containsExactly(1, 2);
    }

}
