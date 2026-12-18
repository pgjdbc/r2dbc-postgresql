/*
 * Copyright 2019 the original author or authors.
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

import io.r2dbc.spi.R2dbcException;
import org.jspecify.annotations.Nullable;

/**
 * Interface for Postgres-specific extension to {@link R2dbcException} providing {@link ErrorDetails}.
 *
 * @see ErrorDetails
 */
public interface PostgresqlException {

    /**
     * Determine whether the given {@link Throwable} is a {@link PostgresqlException} that indicates a connection error, i.e. the connection to the server could not be established or was lost or
     * terminated. Retrying the failed operation with a new connection might succeed, which makes this method useful in retry operators:
     *
     * <pre class="code">
     * Mono.usingWhen(connectionFactory.create(), connection -&gt; …, Connection::close)
     *     .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)).filter(PostgresqlException::isConnectionError));
     * </pre>
     * <p>
     * The following SQL states qualify as connection error:
     * <ul>
     *     <li>{@code 08000} {@code connection_exception}</li>
     *     <li>{@code 08001} {@code sqlclient_unable_to_establish_sqlconnection}</li>
     *     <li>{@code 08003} {@code connection_does_not_exist}</li>
     *     <li>{@code 08004} {@code sqlserver_rejected_establishment_of_sqlconnection}</li>
     *     <li>{@code 08006} {@code connection_failure}</li>
     *     <li>{@code 08007} {@code transaction_resolution_unknown}</li>
     *     <li>{@code 57P01} {@code admin_shutdown}: the server terminated the connection because it is shutting down or the backend was terminated by an administrator</li>
     *     <li>{@code 57P02} {@code crash_shutdown}: the server terminated the connection because another server process exited abnormally</li>
     *     <li>{@code 57P03} {@code cannot_connect_now}: the server is not accepting connections yet, e.g. it is starting up or in recovery</li>
     * </ul>
     * Driver-side connection failures such as I/O errors or a connection that was closed unexpectedly are reported with SQL state {@code 08006} or {@code 08003} and are therefore considered
     * connection errors as well. {@code 08P01} ({@code protocol_violation}) is intentionally not considered a connection error as it indicates a client or server defect that is not resolved by
     * retrying.
     * <p>
     * Note that {@code 08007} indicates that the outcome of a transaction commit is unknown. Retrying a non-idempotent transaction in that case may apply its changes twice.
     * <p>
     * This method intentionally checks only whether {@code throwable} itself is a {@link PostgresqlException} and does not inspect its cause chain.
     *
     * @param throwable the throwable to inspect, can be {@code null}
     * @return {@code true} if {@code throwable} is a {@link PostgresqlException} whose {@link ErrorDetails#getCode() SQL state} indicates a connection error; {@code false} otherwise
     * @see <a href="https://www.postgresql.org/docs/current/errcodes-appendix.html">PostgreSQL Error Codes</a>
     * @since 1.2
     */
    static boolean isConnectionError(@Nullable Throwable throwable) {

        if (!(throwable instanceof PostgresqlException)) {
            return false;
        }

        ErrorDetails errorDetails = ((PostgresqlException) throwable).getErrorDetails();

        switch (errorDetails.getCode()) {
            case "08000": // connection_exception
            case "08001": // sqlclient_unable_to_establish_sqlconnection
            case "08003": // connection_does_not_exist
            case "08004": // sqlserver_rejected_establishment_of_sqlconnection
            case "08006": // connection_failure
            case "08007": // transaction_resolution_unknown
            case "57P01": // admin_shutdown
            case "57P02": // crash_shutdown
            case "57P03": // cannot_connect_now
                return true;
            default:
                return false;
        }
    }

    /**
     * Returns additional error information.
     *
     * @return the {@link ErrorDetails}
     */
    ErrorDetails getErrorDetails();

}
