package com.networkmonitoring.common.model;

public record DisconnectData(
        String reason
) {

    public DisconnectData {
        if (reason == null || reason.isBlank()) {
            throw new IllegalArgumentException(
                    "Disconnect reason must not be empty"
            );
        }
    }
}