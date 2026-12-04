
package com.networkmonitoring.core.config;

import java.time.Duration;
import java.util.Objects;

public record GatewayConfig(
        int port,
        Duration heartbeatInterval,
        Duration heartbeatTimeout,
        Duration commandTimeout
) {

    public GatewayConfig {

        if (port < 0 || port > 65535) {
            throw new IllegalArgumentException(
                    "Invalid server port"
            );
        }

        Objects.requireNonNull(
                heartbeatInterval,
                "Heartbeat interval must not be null"
        );

        Objects.requireNonNull(
                heartbeatTimeout,
                "Heartbeat timeout must not be null"
        );

        Objects.requireNonNull(
                commandTimeout,
                "Command timeout must not be null"
        );

        if (heartbeatInterval.isNegative()
                || heartbeatInterval.isZero()
                || heartbeatInterval.toMillis() == 0) {
            throw new IllegalArgumentException(
                    "Heartbeat interval must be at least one millisecond"
            );
        }

        if (heartbeatTimeout.compareTo(heartbeatInterval) <= 0) {
            throw new IllegalArgumentException(
                    "Heartbeat timeout must exceed heartbeat interval"
            );
        }

        if (commandTimeout.isNegative()
                || commandTimeout.isZero()
                || commandTimeout.toMillis() == 0) {
            throw new IllegalArgumentException(
                    "Command timeout must be at least one millisecond"
            );
        }
    }

    /**
     * Backwards-compatible constructor.
     * Uses a default command timeout of ten seconds.
     */
    public GatewayConfig(
            int port,
            Duration heartbeatInterval,
            Duration heartbeatTimeout
    ) {
        this(
                port,
                heartbeatInterval,
                heartbeatTimeout,
                Duration.ofSeconds(10)
        );
    }

    public long heartbeatIntervalMillis() {
        return heartbeatInterval.toMillis();
    }
}
