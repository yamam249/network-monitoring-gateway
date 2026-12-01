package com.networkmonitoring.common.model;

import java.math.BigDecimal;

public record MetricData(
        String name,
        BigDecimal value,
        String unit
) {

    public MetricData {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(
                    "Metric name must not be empty"
            );
        }

        if (value == null) {
            throw new IllegalArgumentException(
                    "Metric value must not be null"
            );
        }

        if (unit == null || unit.isBlank()) {
            throw new IllegalArgumentException(
                    "Metric unit must not be empty"
            );
        }
    }
}