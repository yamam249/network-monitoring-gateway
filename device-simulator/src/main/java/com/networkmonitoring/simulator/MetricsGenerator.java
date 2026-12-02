package com.networkmonitoring.simulator;

import com.networkmonitoring.common.model.AlertData;
import com.networkmonitoring.common.model.MetricData;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

public class MetricsGenerator {

    private static final double HIGH_CPU_THRESHOLD = 85.0;
    private static final double HIGH_MEMORY_THRESHOLD = 85.0;

  
    public List<MetricData> generateMetrics() {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        BigDecimal cpuUsage = BigDecimal.valueOf(random.nextDouble(10.0, 98.0))
                .setScale(2, RoundingMode.HALF_UP);
        BigDecimal memoryUsage = BigDecimal.valueOf(random.nextDouble(20.0, 98.0))
                .setScale(2, RoundingMode.HALF_UP);
        BigDecimal bytesReceived = BigDecimal.valueOf(random.nextLong(1024, 500_000));
        BigDecimal bytesSent = BigDecimal.valueOf(random.nextLong(1024, 500_000));

        List<MetricData> metrics = new ArrayList<>();
        metrics.add(new MetricData("cpuUsage", cpuUsage, "%"));
        metrics.add(new MetricData("memoryUsage", memoryUsage, "%"));
        metrics.add(new MetricData("bytesReceived", bytesReceived, "bytes"));
        metrics.add(new MetricData("bytesSent", bytesSent, "bytes"));

        return metrics;
    }

   
    public List<AlertData> generateAlerts(List<MetricData> metrics) {
        List<AlertData> alerts = new ArrayList<>();

        for (MetricData metric : metrics) {
            if ("cpuUsage".equals(metric.name()) && metric.value().doubleValue() > HIGH_CPU_THRESHOLD) {
                alerts.add(new AlertData(
                        "HIGH",
                        "HIGH_CPU",
                        "CPU usage exceeded threshold: " + metric.value() + "%"
                ));
            } else if ("memoryUsage".equals(metric.name()) && metric.value().doubleValue() > HIGH_MEMORY_THRESHOLD) {
                alerts.add(new AlertData(
                        "HIGH",
                        "HIGH_MEMORY",
                        "Memory usage exceeded threshold: " + metric.value() + "%"
                ));
            }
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