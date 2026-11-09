package com.networkmonitoring.common.model;

public record AcknowledgementData(
        String commandId,
        String status
) {

    public AcknowledgementData {

        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException(
                    "Command ID must not be empty"
            );
        }

        if (status == null || status.isBlank()) {
            throw new IllegalArgumentException(
                    "Acknowledgement status must not be empty"
            );
        }
    }
}