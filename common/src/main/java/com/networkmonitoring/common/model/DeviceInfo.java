package com.networkmonitoring.common.model;

public record DeviceInfo(
        String deviceName
) {

    public DeviceInfo {
        if (deviceName == null || deviceName.isBlank()) {
            throw new IllegalArgumentException(
                    "Device name must not be empty"
            );
        }
    }
}