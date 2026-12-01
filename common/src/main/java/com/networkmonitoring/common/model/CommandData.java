package com.networkmonitoring.common.model;

import java.util.Map;

public record CommandData(
        String name,
        Map<String, Object> parameters
) {

    public CommandData {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(
                    "Command name must not be empty"
            );
        }

        parameters = parameters == null
                ? Map.of()
                : Map.copyOf(parameters);
    }
}