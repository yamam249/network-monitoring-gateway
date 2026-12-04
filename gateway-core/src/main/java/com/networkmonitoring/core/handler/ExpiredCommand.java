
package com.networkmonitoring.core.handler;

import java.time.Instant;

public record ExpiredCommand(
        String messageId,
        String deviceId,
        String commandId,
        Instant expiresAt
) {
}
