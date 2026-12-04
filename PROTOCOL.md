# Network Monitoring Gateway Protocol

## 1. Overview

This document defines the application-level communication protocol used between the Device Simulator and all three Network Monitoring Gateway implementations:

- Platform Threads Gateway
- Virtual Threads Gateway
- Java NIO Gateway

All implementations must follow the same protocol, message definitions, framing rules, and payload structures.

## 2. Transport and Message Framing

| Property | Specification |
|---|---|
| Transport protocol | TCP |
| Message format | JSON |
| Character encoding | UTF-8 |
| Frame format | Length-prefixed |
| Header size | 4 bytes |
| Byte order | Big-endian |
| Header value | JSON payload length in bytes |
| Maximum JSON payload | 1 MiB (1,048,576 bytes) |

### 2.1 Frame Structure

Every TCP message must be transmitted using the following structure:

```text
[4-byte length header][JSON payload]
```

The 4-byte header contains the length of the JSON payload in bytes. It does not include the header itself.

### 2.2 TCP Stream Handling

TCP does not preserve message boundaries. Therefore, every implementation must correctly handle:

- Messages received across multiple read operations.
- Multiple messages received in one read operation.
- Messages larger than the available read buffer.
- Partial writes and queued outgoing messages.

Every connection must maintain its own framing decoder state.

## 3. Common Message Envelope

Every application message must follow this JSON structure:

```json
{
  "messageId": "550e8400-e29b-41d4-a716-446655440000",
  "correlationId": null,
  "type": "MESSAGE_TYPE",
  "deviceId": "NODE-001",
  "timestamp": 1796155200000,
  "payload": {}
}
```

### 3.1 Envelope Fields

| Field | Type | Description |
|---|---|---|
| messageId | String | Unique UUID identifying this message. |
| correlationId | String or null | Identifies the message being answered. |
| type | String | Application message type. |
| deviceId | String | Device associated with the message. For Gateway-originated messages, this identifies the target device. |
| timestamp | Number | Unix epoch timestamp in milliseconds. |
| payload | JSON object | Message-specific information. |

### 3.2 Message ID Rules

- Every message must have a unique `messageId`.
- A new message must receive a new UUID.
- A response must use `correlationId` to reference the original message's `messageId`.
- Messages that are not responses use `correlationId: null`.

## 4. Supported Message Types

The protocol supports nine message types.

| Message Type | Direction | Description |
|---|---|---|
| REGISTER | Device → Gateway | Register a device. |
| REGISTER_ACK | Gateway → Device | Confirm or reject registration. |
| HEARTBEAT | Device → Gateway | Indicate that the device is active. |
| METRIC | Device → Gateway | Send monitoring measurements. |
| ALERT | Device → Gateway | Report a device alert. |
| COMMAND | Gateway → Device | Send a command to a particular device. |
| ACK | Device → Gateway | Acknowledge a received command. |
| DISCONNECT | Device → Gateway | Request graceful disconnection. |
| ERROR | Gateway → Device | Report an application-level error. |

## 5. Message Payload Definitions

### 5.1 REGISTER

**Direction:** Device → Gateway

Sent by a device immediately after establishing its TCP connection.

Payload:

```json
{
  "deviceName": "Production Server"
}
```

Rules:

- `deviceId` in the outer message envelope identifies the device.
- `deviceName` is required and must not be empty.
- Device IDs must be unique among currently active connections.
- The Gateway associates the device with the TCP connection.

### 5.2 REGISTER_ACK

**Direction:** Gateway → Device

Sent by the Gateway after successfully registering a device.

Payload:

```json
{
  "status": "ACCEPTED",
  "heartbeatIntervalMs": 10000
}
```

Fields:

| Field | Type | Description |
|---|---|---|
| status | String | Registration result. |
| heartbeatIntervalMs | Number | Configured interval between device heartbeats. |

Rules:

- `status` is `ACCEPTED` for successful registration.
- `heartbeatIntervalMs` tells the device how frequently to send heartbeats.
- The response `correlationId` must reference the original REGISTER message's `messageId`.
- A rejected registration must receive an ERROR message.

### 5.3 HEARTBEAT

**Direction:** Device → Gateway

Indicates that the device is still active.

Payload:

```json
{}
```

Rules:

- The payload must be an empty JSON object.
- The Gateway updates the device's last-seen time.
- The device should send heartbeats according to the interval specified by REGISTER_ACK.
- Missing heartbeats beyond the configured timeout cause the device to be marked OFFLINE.

### 5.4 METRIC

**Direction:** Device → Gateway

Contains monitoring information reported by a device.

Payload:

```json
{
  "cpuUsage": 67.5,
  "memoryUsage": 72.1,
  "bytesReceived": 102400,
  "bytesSent": 51200
}
```

Fields:

| Field | Type | Validation |
|---|---|---|
| cpuUsage | Number | Between 0 and 100. |
| memoryUsage | Number | Between 0 and 100. |
| bytesReceived | Integer | Must be non-negative. |
| bytesSent | Integer | Must be non-negative. |

Rules:

- Each METRIC message contains the latest values for all four measurements.
- The Gateway validates and stores the latest metrics for each device.
- Invalid metric values must be rejected.

### 5.5 ALERT

**Direction:** Device → Gateway

Reports a device-generated alert.

Payload:

```json
{
  "severity": "WARNING",
  "code": "HIGH_CPU",
  "description": "CPU usage exceeded the configured threshold"
}
```

Fields:

| Field | Type | Description |
|---|---|---|
| severity | String | Alert severity. |
| code | String | Identifier describing the alert. |
| description | String | Human-readable explanation. |

Example alert codes:

- HIGH_CPU
- HIGH_MEMORY
- CONNECTIVITY_ISSUE

The Gateway validates and records the latest alert for the device.

### 5.6 COMMAND

**Direction:** Gateway → Device

Sends an instruction to a particular registered device.

Payload:

```json
{
  "commandId": "CMD-1001",
  "command": "GET_STATUS"
}
```

Supported commands:

| Command | Description |
|---|---|
| GET_STATUS | Request the current simulated device status. |
| RESTART_SIMULATION | Simulate restarting the device. |

Fields:

| Field | Type | Description |
|---|---|---|
| commandId | String | Unique identifier for the command. |
| command | String | Command name. |

Rules:

- Commands must target a registered online device.
- Every command must have a unique commandId.
- The outer message `messageId` uniquely identifies the COMMAND message.
- The device must respond with an ACK.

### 5.7 ACK

**Direction:** Device → Gateway

Acknowledges a previously received COMMAND.

Payload:

```json
{
  "commandId": "CMD-1001",
  "status": "SUCCESS"
}
```

Fields:

| Field | Type | Description |
|---|---|---|
| commandId | String | Identifier of the acknowledged command. |
| status | String | Command execution result. |

Supported status examples:

- SUCCESS
- FAILED

Rules:

- The ACK must contain the original commandId.
- The outer `correlationId` must equal the original COMMAND message's `messageId`.
- The Gateway verifies that the acknowledgement belongs to the expected device and command.
- The Gateway records the acknowledgement.

### 5.8 DISCONNECT

**Direction:** Device → Gateway

Requests a graceful disconnection.

Payload:

```json
{
  "reason": "NORMAL_SHUTDOWN"
}
```

Rules:

- The Gateway marks the device as DISCONNECTED.
- The Gateway closes the associated connection.
- Pending commands for the device are discarded.

### 5.9 ERROR

**Direction:** Gateway → Device

Reports an application-level protocol or processing error.

Payload:

```json
{
  "code": "INVALID_MESSAGE",
  "description": "The received message is invalid"
}
```

Example error codes:

| Error Code | Description |
|---|---|
| INVALID_ENVELOPE | Required envelope fields are missing or invalid. |
| INVALID_PAYLOAD | The message payload is invalid. |
| DEVICE_ALREADY_CONNECTED | Another active connection uses the device ID. |
| NOT_REGISTERED | The device has not registered. |
| DEVICE_ID_MISMATCH | The message device ID does not match the connection. |
| UNEXPECTED_MESSAGE_TYPE | The message direction or type is invalid. |
| UNKNOWN_COMMAND_ACK | No pending command matches the acknowledgement. |

Rules:

- ERROR messages are generated by the Gateway.
- When possible, the error's `correlationId` references the message that caused the error.
- A malformed JSON frame that cannot be decoded may be handled by closing the connection and recording a protocol error.

## 6. Correlation Rules

| Response | Required correlationId |
|---|---|
| REGISTER_ACK | Original REGISTER messageId |
| ACK | Original COMMAND messageId |
| ERROR | MessageId that caused the error, when available |

The `commandId` inside COMMAND and ACK payloads is a separate application-level command identifier. It does not replace the outer messageId or correlationId.

## 7. Device Registration and Connection Lifecycle

1. A device establishes a TCP connection with the Gateway.
2. The device immediately sends REGISTER.
3. The Gateway validates the message and device ID.
4. The Gateway creates a device session and associates it with the connection.
5. The Gateway sends REGISTER_ACK.
6. The device periodically sends HEARTBEAT and METRIC messages.
7. The device may send ALERT messages when a monitoring threshold is exceeded.
8. The Gateway may send COMMAND messages to individual devices.
9. The device replies to commands using ACK.
10. The device may request graceful disconnection using DISCONNECT.

### 7.1 Device States

| State | Meaning |
|---|---|
| ONLINE | Device is connected and active. |
| OFFLINE | Heartbeat timeout exceeded. |
| DISCONNECTED | Device requested graceful disconnection. |
| CONNECTION_LOST | Connection ended unexpectedly. |

The Gateway must distinguish between a heartbeat timeout, a graceful disconnection, and an unexpected connection loss.

A device may reconnect using the same device ID after its previous connection is no longer active.

## 8. Timestamp Convention

All timestamps in the outer message envelope use Unix epoch milliseconds.

Timestamps represent the time the message was created by its sender.

The Gateway should use its own receive time when updating a session's last-seen time, rather than relying exclusively on the device's clock.

## 9. Payload and Validation Rules

- All payloads must be JSON objects.
- HEARTBEAT must contain an empty JSON object.
- Required string fields must not be null or empty.
- Numeric metric values must satisfy their specified ranges.
- Byte counters must be non-negative integers.
- All message types must use the exact uppercase names defined in this document.
- A device must register before sending other device-originated application messages.
- Devices must not send Gateway-originated message types.
- Invalid messages must be counted as protocol errors.

## 10. Implementation Equivalence

The following implementations must use this same protocol and provide equivalent functional behavior:

1. Platform Threads Gateway
2. Virtual Threads Gateway
3. Java NIO Gateway

All implementations must support device registration, heartbeat monitoring, metrics, alerts, command execution, acknowledgement handling, connection management, multiple simultaneous devices, and Gateway statistics.
