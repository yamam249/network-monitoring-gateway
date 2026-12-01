package com.networkmonitoring.common.protocol;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.networkmonitoring.common.message.Message;

import java.io.IOException;

public class JsonMessageDecoder {

    private final ObjectMapper objectMapper;

    public JsonMessageDecoder() {
        this.objectMapper = new ObjectMapper();
    }

    public Message decode(byte[] jsonBytes) throws IOException {

        if (jsonBytes == null || jsonBytes.length == 0) {
            throw new IllegalArgumentException(
                "JSON bytes must not be null or empty"
            );
        }

        Message message = objectMapper.readValue(
            jsonBytes,
            Message.class
        );

        if (message == null) {
            throw new IllegalArgumentException(
                "JSON must contain a message object"
            );
        }

        return message;
    }
}