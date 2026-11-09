package com.networkmonitoring.simulator;

import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.MetricData;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class MetricsGenerator {

    private static final double HIGH_CPU_THRESHOLD = 85.0;
    private static final double HIGH_MEMORY_THRESHOLD = 85.0;

    public MetricData generateMetrics() {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        double cpuUsage = Math.round(random.nextDouble(10.0, 98.0) * 100.0) / 100.0;
        double memoryUsage = Math.round(random.nextDouble(20.0, 98.0) * 100.0) / 100.0;
        long bytesReceived = random.nextLong(1024L, 500_000L);
        long bytesSent = random.nextLong(1024L, 500_000L);

        return new MetricData(
                cpuUsage,
                memoryUsage,
                bytesReceived,
                bytesSent
        );
    }

    public List<AlertData> generateAlerts(MetricData metrics) {
        List<AlertData> alerts = new ArrayList<>();

        if (metrics.cpuUsage() > HIGH_CPU_THRESHOLD) {
            alerts.add(new AlertData(
                    "HIGH",
                    "HIGH_CPU",
                    "CPU usage exceeded threshold: " + metrics.cpuUsage() + "%"
            ));
        }

        if (metrics.memoryUsage() > HIGH_MEMORY_THRESHOLD) {
            alerts.add(new AlertData(
                    "HIGH",
                    "HIGH_MEMORY",
                    "Memory usage exceeded threshold: " + metrics.memoryUsage() + "%"
            ));
        }

        if (ThreadLocalRandom.current().nextInt(100) < 5) {
            alerts.add(new AlertData(
                    "MEDIUM",
                    "CONNECTIVITY_ISSUE",
                    "Intermittent network packet loss detected"
            ));
        }

        return alerts;
    }
}