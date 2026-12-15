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

import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.postgresql.api.PostgresqlResult;
import io.r2dbc.spi.R2dbcDataIntegrityViolationException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcOperations;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.stream.Stream;

/**
 * Integration tests for compatibility mode using {@link PostgresqlStatement}.
 */
class PostgresqlStatementCompatibilityModeIntegrationTests extends AbstractIntegrationTests {

    @BeforeEach
    void setUp() {
        super.setUp();
        getJdbcOperations().execute("DROP TABLE IF EXISTS test");
        getJdbcOperations().execute("CREATE TABLE test (id SERIAL PRIMARY KEY, val VARCHAR(255))");
        getJdbcOperations().execute("INSERT INTO test (val) VALUES ('a'), ('a'), ('b'), ('c'), ('c')");

        getJdbcOperations().execute("DROP TABLE IF EXISTS test_deferred");
        getJdbcOperations().execute("CREATE TABLE test_deferred (id INT PRIMARY KEY, parent INT REFERENCES test_deferred (id) DEFERRABLE INITIALLY DEFERRED)");
    }

    @AfterEach
    void tearDown() {
        super.tearDown();
        getJdbcOperations().execute("DROP TABLE IF EXISTS test");
    }

    private JdbcOperations getJdbcOperations() {
        return SERVER.getJdbcOperations();
    }

    @ParameterizedTest
    @MethodSource("statementsInTx")
    void shouldRunStatementInTxWithFetchSize(boolean compatibilityMode, String sql) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        try {
            connection.beginTransaction().as(StepVerifier::create).verifyComplete();

            connection.createStatement(sql).fetchSize(1).bind("$1", "b").execute().flatMap(PostgresqlResult::getRowsUpdated).as(StepVerifier::create).expectNextCount(1).verifyComplete();
            connection.createStatement("SELECT " + 42).execute().flatMap(it1 -> it1.map(row1 -> row1.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();
            connection.createStatement("SELECT " + 43).execute().flatMap(it -> it.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(43).verifyComplete();

            connection.commitTransaction().as(StepVerifier::create).verifyComplete();
        } finally {
            connection.close().block();
        }
    }

    static Stream<Arguments> statementsInTx() {
        return Stream.of(true, false).flatMap(compatibilityMode -> Stream.of("INSERT INTO test (val) VALUES ($1)", "UPDATE test SET val = 'x' WHERE val = $1", "DELETE FROM test WHERE val = $1",
            "INSERT INTO test (val) VALUES ($1) RETURNING id").map(sql -> Arguments.of(compatibilityMode, sql)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRunEmptyStatementInTxWithFetchSize(boolean compatibilityMode) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        try {
            connection.beginTransaction().as(StepVerifier::create).verifyComplete();

            connection.createStatement("/* */").fetchSize(1).execute().flatMap(PostgresqlResult::getRowsUpdated).as(StepVerifier::create).expectComplete().verify(Duration.ofSeconds(5));
            connection.createStatement("SELECT " + 42).execute().flatMap(it -> it.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();

            connection.commitTransaction().as(StepVerifier::create).verifyComplete();
        } finally {
            connection.close().block();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldRunStatementCreatedInTxAfterCommitWithFetchSize(boolean compatibilityMode) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        try {
            connection.beginTransaction().as(StepVerifier::create).verifyComplete();

            connection.commitTransaction().thenMany(connection.createStatement("SELECT x FROM generate_series(1,5) x").fetchSize(2).execute())
                .flatMap(it -> it.map(row -> row.get(0, Integer.class)))
                .as(StepVerifier::create).expectNext(1, 2, 3, 4, 5).expectComplete().verify(Duration.ofSeconds(5));
            connection.createStatement("SELECT " + 42).execute().flatMap(it -> it.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();
        } finally {
            connection.close().block();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldReportDeferredConstraintOfStatementCreatedInTxAfterCommitWithFetchSize(boolean compatibilityMode) {


        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        try {
            connection.beginTransaction().as(StepVerifier::create).verifyComplete();

            connection.commitTransaction().thenMany(connection.createStatement("INSERT INTO test_deferred VALUES (1, 999)").fetchSize(1).execute())
                .flatMap(PostgresqlResult::getRowsUpdated)
                .as(StepVerifier::create).expectNext(1L).expectError(R2dbcDataIntegrityViolationException.class).verify(Duration.ofSeconds(5));
            connection.createStatement("SELECT " + 42).execute().flatMap(it -> it.map(row -> row.get(0, Integer.class))).as(StepVerifier::create).expectNext(42).verifyComplete();
        } finally {
            connection.close().block();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shouldNotLeakDeferredConstraintResponsesOfStatementRacingCommitWithFetchSize(boolean compatibilityMode) {

        PostgresqlConnection connection = getConnectionFactory(builder -> builder.compatibilityMode(compatibilityMode)).create().block();

        try {
            for (int i = 0; i < 100; i++) {

                int value = i;
                connection.beginTransaction()
                    .thenMany(Flux.merge(connection.commitTransaction(), connection.createStatement("INSERT INTO test_deferred VALUES ($1, 999)").fetchSize(1).bind("$1", value).execute()
                            .flatMap(PostgresqlResult::getRowsUpdated))
                        .onErrorResume(R2dbcDataIntegrityViolationException.class, e -> Mono.empty()))
                    .thenMany(connection.createStatement("SELECT " + value).execute())
                    .flatMap(it -> it.map(row -> row.get(0, Integer.class)))
                    .as(StepVerifier::create).expectNext(value).expectComplete().verify(Duration.ofSeconds(5));
            }
        } finally {
            connection.close().block();
        }
    }

}
