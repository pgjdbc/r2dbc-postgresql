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

import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.postgresql.api.PostgresqlException;
import io.r2dbc.postgresql.api.PostgresqlResult;
import io.r2dbc.postgresql.client.Client;
import io.r2dbc.postgresql.client.TransactionStatus;
import io.r2dbc.spi.R2dbcBadGrammarException;
import io.r2dbc.spi.R2dbcException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.test.StepVerifier;

import java.lang.reflect.Field;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for various error cases using {@link PostgresqlConnection}.
 */
final class PostgresqlConnectionErrorsIntegrationTests extends AbstractIntegrationTests {

    @Test
    void commitShouldRecoverFromFailedTransaction() {

        this.connection.beginTransaction().as(StepVerifier::create).verifyComplete();
        this.connection.createStatement("error").execute().flatMap(PostgresqlResult::getRowsUpdated).as(StepVerifier::create).verifyError(R2dbcBadGrammarException.class);

        this.connection.commitTransaction().as(StepVerifier::create).verifyErrorSatisfies(throwable -> {
            assertThat(throwable).isInstanceOf(R2dbcException.class);

            Client client = extractClient();
            assertThat(client.getTransactionStatus()).isEqualTo(TransactionStatus.IDLE);
        });

        assertThat(this.connection.isAutoCommit()).isTrue();
    }

    private Client extractClient() {
        try {
            Field field = io.r2dbc.postgresql.PostgresqlConnection.class.getDeclaredField("client");
            field.setAccessible(true);
            return (Client) field.get(this.connection);
        } catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void rollbackShouldRecoverFromFailedTransaction() {

        this.connection.beginTransaction().as(StepVerifier::create).verifyComplete();
        this.connection.createStatement("error").execute().flatMap(PostgresqlResult::getRowsUpdated).as(StepVerifier::create).verifyError(R2dbcBadGrammarException.class);

        this.connection.rollbackTransaction().as(StepVerifier::create).verifyComplete();

        assertThat(this.connection.isAutoCommit()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rollbackShouldRecoverFromFailedCursorFetch(boolean compatibilityMode) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        connection.beginTransaction().as(StepVerifier::create).verifyComplete();
        connection.createStatement("SELECT 1 / ($1 - $1)").bind(0, 1).fetchSize(1).execute().flatMap(r -> r.map(row -> row.get(0))).as(StepVerifier::create).verifyError(R2dbcBadGrammarException.class);

        connection.rollbackTransaction().as(StepVerifier::create).verifyComplete();

        connection.createStatement("SELECT 42").execute().flatMap(r -> r.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();

        connection.close().as(StepVerifier::create).verifyComplete();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rollbackShouldRecoverFromDeallocatedStatementInCursorFetch(boolean compatibilityMode) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        connection.createStatement("SELECT 1 WHERE $1 = $1").bind(0, 1).fetchSize(1).execute().flatMap(r -> r.map(row -> row.get(0))).as(StepVerifier::create).expectNextCount(1).verifyComplete();
        connection.createStatement("DEALLOCATE ALL").execute().flatMap(PostgresqlResult::getRowsUpdated).as(StepVerifier::create).verifyComplete();

        connection.beginTransaction().as(StepVerifier::create).verifyComplete();
        connection.createStatement("SELECT 1 WHERE $1 = $1").bind(0, 1).fetchSize(1).execute().flatMap(r -> r.map(row -> row.get(0))).as(StepVerifier::create).verifyError(R2dbcException.class);

        connection.rollbackTransaction().as(StepVerifier::create).expectComplete().verify(Duration.ofSeconds(5));

        connection.createStatement("SELECT 42").execute().flatMap(r -> r.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();

        connection.close().as(StepVerifier::create).verifyComplete();
    }

    @Test
    void terminatedBackendShouldReportConnectionError() {

        PostgresqlConnection victim = getConnectionFactory().create().block();

        Integer pid = victim.createStatement("SELECT pg_backend_pid()").execute().flatMap(r -> r.map(row -> row.get(0, Integer.class))).blockLast();

        this.connection.createStatement("SELECT pg_terminate_backend($1)").bind(0, pid).execute().flatMap(r -> r.map(row -> row.get(0, Boolean.class))).as(StepVerifier::create).expectNext(true).verifyComplete();

        victim.createStatement("SELECT 1").execute().flatMap(r -> r.map(row -> row.get(0))).as(StepVerifier::create).expectErrorMatches(PostgresqlException::isConnectionError).verify(Duration.ofSeconds(5));

        victim.close().onErrorComplete().block(Duration.ofSeconds(5));
    }

}
