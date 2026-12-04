package com.networkmonitoring.common.model;

import java.util.Set;

public record CommandData(
        String commandId,
        String command
) {

    private static final Set<String> SUPPORTED_COMMANDS = Set.of(
            "GET_STATUS",
            "RESTART_SIMULATION"
    );

    public CommandData {
        if (commandId == null || commandId.isBlank()) {
            throw new IllegalArgumentException(
                    "Command ID must not be empty"
            );
        }

        if (command == null || !SUPPORTED_COMMANDS.contains(command)) {
            throw new IllegalArgumentException(
                    "Unsupported command: " + command
            );
        }
    }
}