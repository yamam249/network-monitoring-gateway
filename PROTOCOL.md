
# Network Monitoring Gateway Protocol

## 1. Transport

- Transport protocol: TCP
- Message format: JSON
- Character encoding: UTF-8
- Frame header: 4 bytes
- Byte order: Big-endian
- Header value: JSON payload length in bytes
- Maximum JSON payload: 1 MiB

## 2. Common Message Envelope

Every message follows this structure:

{
  "messageId": "unique-message-id",
  "correlationId": null,
  "type": "MESSAGE_TYPE",
  "deviceId": "device-001",
  "timestamp": 1796155200000,
  "payload": {}
}

Fields:

- messageId: Unique UUID identifying the message.
- correlationId: ID of the message being answered, or null.
- type: Message type.
- deviceId: Device associated with the message.
- timestamp: Unix timestamp in milliseconds.
- payload: JSON object containing message-specific data.

## 3. Message Types and Payloads

### REGISTER

Device registration.

{
  "deviceType": "TEMPERATURE_SENSOR",
  "location": "LABORATORY"
}

### REGISTER_ACK

Registration response.

{
  "status": "ACCEPTED",
  "heartbeatIntervalMs": 10000
}

### HEARTBEAT

Device heartbeat.

{}

### METRIC

Device measurement. One metric per message.

{
  "name": "temperature",
  "value": 24.5,
  "unit": "C"
}

### ALERT

Device alert.

{
  "severity": "WARNING",
  "code": "HIGH_TEMPERATURE",
  "description": "Temperature exceeded the configured limit"
}

### COMMAND

Gateway command to a device.

{
  "name": "SET_REPORTING_INTERVAL",
  "parameters": {
    "intervalMs": 5000
  }
}

### ACK

Acknowledgement of a command.

{
  "status": "SUCCESS",
  "details": "Command executed"
}

The ACK correlationId must contain the original COMMAND messageId.

### DISCONNECT

Device disconnection notification.

{
  "reason": "NORMAL_SHUTDOWN"
}

### ERROR

Error notification.

{
  "code": "INVALID_MESSAGE",
  "description": "Message could not be processed"
}

## 4. Correlation Rules

- Every new message gets a unique messageId.
- Responses use correlationId to reference the original messageId.
- REGISTER_ACK references the REGISTER message.
- ACK references the COMMAND message.
- ERROR references the affected message when applicable.

## 5. Timestamp Convention

All timestamps use Unix epoch milliseconds.

## 6. Payload Convention

- Payloads are JSON objects.
- HEARTBEAT uses an empty JSON object.
- Numeric measurements use JSON numbers.
- All enum-like values use uppercase strings.
