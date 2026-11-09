package com.networkmonitoring.performance;

import java.util.Locale;

public record BenchmarkResult(
        String gatewayName,
        int deviceCount,
        long durationMs,
        long totalAccepted,
        long currentlyActiveAtEnd,
        long messagesReceived,
        long messagesSent,
        long disconnectedDevices,
        long protocolErrors
) {
    public double throughputMessagesPerSec() {
        if (durationMs <= 0) {
            return 0.0;
        }
        return (messagesReceived * 1000.0) / durationMs;
    }

    public String toCsvRow() {
        return String.format(
                Locale.ROOT,
                "%s,%d,%d,%d,%d,%d,%d,%d,%d,%.2f",
                gatewayName,
                deviceCount,
                durationMs,
                totalAccepted,
                currentlyActiveAtEnd,
                messagesReceived,
                messagesSent,
                disconnectedDevices,
                protocolErrors,
                throughputMessagesPerSec()
        );
    }

    public static String csvHeader() {
        return "gateway,devices,duration_ms,total_accepted,active_at_end,messages_received,messages_sent,disconnected_devices,protocol_errors,msg_per_sec";
    }
}
