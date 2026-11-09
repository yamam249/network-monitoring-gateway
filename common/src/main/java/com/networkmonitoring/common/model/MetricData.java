package com.networkmonitoring.common.model;

public record MetricData(
        double cpuUsage,
        double memoryUsage,
        long bytesReceived,
        long bytesSent
) {

    public MetricData {

        if (!Double.isFinite(cpuUsage) ||
                cpuUsage < 0 || cpuUsage > 100) {
            throw new IllegalArgumentException(
                    "CPU usage must be between 0 and 100"
            );
        }

        if (!Double.isFinite(memoryUsage) ||
                memoryUsage < 0 || memoryUsage > 100) {
            throw new IllegalArgumentException(
                    "Memory usage must be between 0 and 100"
            );
        }

        if (bytesReceived < 0 || bytesSent < 0) {
            throw new IllegalArgumentException(
                    "Network byte counts cannot be negative"
            );
        }
    }
}