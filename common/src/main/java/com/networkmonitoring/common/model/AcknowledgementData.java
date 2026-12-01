package com.networkmonitoring.common.model;

public record AcknowledgementData(
        String status,
        String details
) {

    public AcknowledgementData {
        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException(
                    "Acknowledgement status must not be empty"
            );
        }
    }
}