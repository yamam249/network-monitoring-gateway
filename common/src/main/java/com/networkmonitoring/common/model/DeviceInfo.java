package com.networkmonitoring.common.model;

public record DeviceInfo(
        String deviceType,
        String location
) {

    public DeviceInfo {
        if (deviceType == null || deviceType.isBlank()) {
            throw new IllegalArgumentException(
                    "Device type must not be empty"
            );
        }

        if (location == null || location.isBlank()) {
            throw new IllegalArgumentException(
                    "Device location must not be empty"
            );
        }
    }
}