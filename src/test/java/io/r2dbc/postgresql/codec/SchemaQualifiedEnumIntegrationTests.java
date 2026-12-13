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

package io.r2dbc.postgresql.codec;

import io.r2dbc.postgresql.PostgresqlConnectionFactory;
import io.r2dbc.postgresql.api.PostgresqlConnection;
import io.r2dbc.postgresql.api.PostgresqlResult;
import io.r2dbc.postgresql.util.PostgresqlServerExtension;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcOperations;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

final class SchemaQualifiedEnumIntegrationTests {

    @RegisterExtension
    static final PostgresqlServerExtension SERVER = new PostgresqlServerExtension();

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    private static boolean schemasCreated;

    @BeforeAll
    static void createTypes() {
        JdbcOperations jdbc = SERVER.getJdbcOperations();
        jdbc.execute("CREATE SCHEMA enum_orders; CREATE SCHEMA enum_payments; CREATE SCHEMA enum_extra; " +
            "CREATE TYPE enum_orders.status AS ENUM ('NEW', 'SHIPPED'); " +
            "CREATE TYPE enum_payments.status AS ENUM ('PENDING', 'PAID'); " +
            "CREATE TYPE enum_extra.status AS ENUM ('OTHER'); " +
            "CREATE DOMAIN enum_extra.not_enum AS text; CREATE TYPE enum_orders.not_enum AS ENUM ('NEW')");
        schemasCreated = true;
    }

    @AfterAll
    static void dropTypes() {
        if (schemasCreated) {
            SERVER.getJdbcOperations().execute("DROP SCHEMA enum_orders, enum_payments, enum_extra CASCADE");
        }
    }

    @ParameterizedTest
    @CsvSource({"'enum_orders,enum_payments',false", "'enum_payments,enum_orders',true", "'enum_extra,enum_orders',true", "enum_extra,false"})
    void roundTrip(String searchPath, boolean reverse) {
        EnumCodec.Builder builder = EnumCodec.builder();
        if (reverse) {
            builder.withEnum("enum_payments", "status", PaymentStatus.class).withEnum("enum_orders", "status", OrderStatus.class);
        } else {
            builder.withEnum("enum_orders", "status", OrderStatus.class).withEnum("enum_payments", "status", PaymentStatus.class);
        }

        Mono.usingWhen(connect(builder, searchPath), connection -> {
            String create = "CREATE TEMP TABLE statuses (o enum_orders.status, p enum_payments.status, oa enum_orders.status[], pa enum_payments.status[])";
            return connection.createStatement(create).execute().flatMap(PostgresqlResult::getRowsUpdated).then()
                .thenMany(connection.createStatement("INSERT INTO statuses VALUES ($1, $2, $3, $4)")
                    .bind(0, OrderStatus.NEW).bind(1, PaymentStatus.PAID)
                    .bind(2, new OrderStatus[]{OrderStatus.SHIPPED, null}).bind(3, new PaymentStatus[]{null, PaymentStatus.PENDING})
                    .add().bindNull(0, OrderStatus.class).bindNull(1, PaymentStatus.class)
                    .bind(2, new OrderStatus[0]).bind(3, new PaymentStatus[0]).execute())
                .flatMap(PostgresqlResult::getRowsUpdated).then()
                .thenMany(connection.createStatement("SELECT * FROM statuses ORDER BY o NULLS LAST").execute())
                .flatMap(result -> result.map((row, metadata) -> new Object[]{row.get(0), row.get(1), row.get(2), row.get(3)}))
                .collectList().doOnNext(rows -> {
                    assertThat(rows).hasSize(2);
                    assertThat(rows.get(0)).containsExactly(OrderStatus.NEW, PaymentStatus.PAID,
                        new OrderStatus[]{OrderStatus.SHIPPED, null}, new PaymentStatus[]{null, PaymentStatus.PENDING});
                    assertThat(rows.get(1)).containsExactly(null, null, new OrderStatus[0], new PaymentStatus[0]);
                }).thenMany(connection.createStatement("SELECT $1, $2, $3, $4, pg_typeof($1) = 'enum_orders.status'::regtype " +
                        "AND pg_typeof($2) = 'enum_payments.status'::regtype AND pg_typeof($3) = 'enum_orders.status[]'::regtype " +
                        "AND pg_typeof($4) = 'enum_payments.status[]'::regtype")
                    .bindNull(0, OrderStatus.class).bindNull(1, PaymentStatus.class)
                    .bindNull(2, OrderStatus[].class).bindNull(3, PaymentStatus[].class).execute())
                .flatMap(result -> result.map((row, metadata) -> {
                    assertThat(row.get(0, OrderStatus.class)).isNull();
                    assertThat(row.get(1, PaymentStatus.class)).isNull();
                    assertThat(row.get(2, OrderStatus[].class)).isNull();
                    assertThat(row.get(3, PaymentStatus[].class)).isNull();
                    return row.get(4, Boolean.class);
                })).single();
        }, PostgresqlConnection::close).as(StepVerifier::create).expectNext(true).expectComplete().verify(TIMEOUT);
    }

    @ParameterizedTest
    @CsvSource({"no_such_enum_schema,status", "enum_extra,not_enum", "enum_payments,not_enum"})
    void missingRegistrationDoesNotBindAnotherType(String schema, String name) {
        EnumCodec.Builder builder = EnumCodec.builder().withEnum(schema, name, OrderStatus.class);
        Mono.usingWhen(connect(builder, "enum_orders"), connection ->
            Mono.fromRunnable(() -> assertThatIllegalArgumentException().isThrownBy(() ->
                connection.createStatement("SELECT $1").bind(0, OrderStatus.NEW))).thenMany(
                connection.createStatement("SELECT 'NEW'::enum_orders." + name).execute())
                .flatMap(result -> result.map((row, metadata) -> row.get(0))).single(),
            PostgresqlConnection::close).as(StepVerifier::create).expectNext("NEW").expectComplete().verify(TIMEOUT);
    }

    @Test
    void mixedRegistrations() {
        EnumCodec.Builder builder = EnumCodec.builder().withEnum("not_enum", OrderStatus.class).withEnum("enum_payments", "status", PaymentStatus.class);
        Mono.usingWhen(connect(builder, "enum_orders"), connection ->
            connection.createStatement("SELECT $1, $2").bind(0, OrderStatus.NEW).bind(1, PaymentStatus.PAID).execute()
                .flatMap(result -> result.map((row, metadata) -> new Object[]{row.get(0), row.get(1)})).single(),
            PostgresqlConnection::close).as(StepVerifier::create)
            .assertNext(row -> assertThat(row).containsExactly(OrderStatus.NEW, PaymentStatus.PAID)).expectComplete().verify(TIMEOUT);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsOverlappingRegistrations(boolean qualifiedFirst) {
        EnumCodec.Builder builder = EnumCodec.builder();
        if (qualifiedFirst) {
            builder.withEnum("enum_payments", "status", PaymentStatus.class).withEnum("status", OrderStatus.class);
        } else {
            builder.withEnum("status", OrderStatus.class).withEnum("enum_payments", "status", PaymentStatus.class);
        }
        connect(builder, "enum_orders").flatMap(PostgresqlConnection::close).as(StepVerifier::create)
            .expectErrorSatisfies(error -> assertThat(error).hasRootCauseInstanceOf(IllegalArgumentException.class)
                .rootCause().hasMessageContaining("enum_payments.status")).verify(TIMEOUT);
    }

    private Mono<PostgresqlConnection> connect(EnumCodec.Builder builder, String searchPath) {
        return new PostgresqlConnectionFactory(SERVER.configBuilder().schema(searchPath).codecRegistrar(builder.build()).build()).create()
            .cast(PostgresqlConnection.class);
    }

    enum OrderStatus {
        NEW, SHIPPED
    }

    enum PaymentStatus {
        PENDING, PAID
    }

}
