package com.networkmonitoring.common.model;

public record ErrorData(
        String code,
        String description
) {

    public ErrorData {
        if (code == null || code.isBlank()) {
            throw new IllegalArgumentException(
                    "Error code must not be empty"
            );
        }

        if (description == null || description.isBlank()) {
            throw new IllegalArgumentException(
                    "Error description must not be empty"
            );
        }
    }
}