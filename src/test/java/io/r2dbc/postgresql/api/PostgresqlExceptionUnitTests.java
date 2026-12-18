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

package io.r2dbc.postgresql.api;

import io.r2dbc.spi.R2dbcNonTransientResourceException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link PostgresqlException}.
 */
final class PostgresqlExceptionUnitTests {

    @ParameterizedTest
    @ValueSource(strings = {"08000", "08001", "08003", "08004", "08006", "08007", "57P01", "57P02", "57P03"})
    void shouldConsiderConnectionErrorSqlStates(String sqlState) {
        assertThat(PostgresqlException.isConnectionError(new TestPostgresqlException(sqlState))).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"08P01", "28000", "28P01", "40001", "40P01", "42601", "53300", "57014", "57P04", "99999"})
    void shouldNotConsiderOtherSqlStates(String sqlState) {
        assertThat(PostgresqlException.isConnectionError(new TestPostgresqlException(sqlState))).isFalse();
    }

    @Test
    void shouldNotConsiderNonPostgresqlExceptions() {

        assertThat(PostgresqlException.isConnectionError(null)).isFalse();
        assertThat(PostgresqlException.isConnectionError(new IOException("Connection reset"))).isFalse();
        assertThat(PostgresqlException.isConnectionError(new R2dbcNonTransientResourceException("Connection failure", "08006"))).isFalse();
    }

    @Test
    void shouldNotInspectCause() {

        RuntimeException wrapper = new RuntimeException(new TestPostgresqlException("08006"));

        assertThat(PostgresqlException.isConnectionError(wrapper)).isFalse();
    }

    @Test
    void shouldConsiderErrorDetailsFromErrorResponse() {

        assertThat(PostgresqlException.isConnectionError(new TestPostgresqlException(ErrorDetails.fromMessage("no code")))).isFalse();
        assertThat(PostgresqlException.isConnectionError(new TestPostgresqlException(ErrorDetails.fromCodeAndMessage("57P01", "terminating connection due to administrator command")))).isTrue();
    }

    static final class TestPostgresqlException extends R2dbcNonTransientResourceException implements PostgresqlException {

        private final ErrorDetails errorDetails;

        TestPostgresqlException(String sqlState) {
            this(ErrorDetails.fromCodeAndMessage(sqlState, "error"));
        }

        TestPostgresqlException(ErrorDetails errorDetails) {
            super(errorDetails.getMessage(), errorDetails.getCode());
            this.errorDetails = errorDetails;
        }

        @Override
        public ErrorDetails getErrorDetails() {
            return this.errorDetails;
        }

    }

}
