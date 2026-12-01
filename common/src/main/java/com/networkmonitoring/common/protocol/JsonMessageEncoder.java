package com.networkmonitoring.common.protocol;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networkmonitoring.common.message.Message;

import java.util.Objects;

public class JsonMessageEncoder {

    private final ObjectMapper objectMapper;

    public JsonMessageEncoder() {
        this.objectMapper = new ObjectMapper();
    }

    public byte[] encode(Message message) throws JsonProcessingException {

        Objects.requireNonNull(message, "Message must not be null");

        return objectMapper.writeValueAsBytes(message);
    }
}