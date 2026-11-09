package com.networkmonitoring.core.stats;

public record GatewayStatsSnapshot(
        long totalAccepted,
        long currentlyActive,
        long messagesReceived,
        long messagesSent,
        long disconnectedDevices,
        long protocolErrors
) {
}