package com.networkmonitoring.common.model;

public record AlertData(
        String severity,
        String code,
        String description
) {

    public AlertData {
        if (severity == null || severity.isBlank()) {
            throw new IllegalArgumentException(
                    "Alert severity must not be empty"
            );
        }

        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException(
                    "Alert code must not be empty"
            );
        }

        if (description == null || description.isBlank()) {
            throw new IllegalArgumentException(
                    "Alert description must not be empty"
            );
        }
    }
}