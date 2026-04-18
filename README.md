# KClone

A **minimal, Kafka-inspired commit log** implemented in Java. It models topics, a single partition per topic, append-only storage on disk, and reads by offset—useful as a teaching aid, prototype, or embeddable building block rather than a production Kafka replacement.

## What it does

| Concept | Behavior |
|--------|-----------|
| **Broker** | Holds topics in memory; persists each topic’s messages under a configurable log directory (default `kafka-logs/`). |
| **Topic** | One topic name maps to **one partition** (partition id `0`). |
| **Log** | Each partition uses a file `{logDir}/{topicName}-0.log`. Lines are stored as `offset|payload`. |
| **Append** | Assigns monotonic offsets; survives restarts by scanning the last line of the log file. |
| **Read** | Returns all messages whose offset is **≥** the requested starting offset. |

There is **no cluster**, **no replication**, **no consumer groups**, and **no wire protocol** in this codebase—the focus is the core log semantics and Spring-friendly embedding.

## Requirements

- **Java 21**
- **Gradle** (wrapper included)

## Build & run

```bash
./gradlew build
./gradlew test
./gradlew bootRun
```

The application starts a Spring Boot context with a singleton `Broker` bean. Wire your own controllers, scheduled jobs, or CLI runners to call `createTopic`, `appendMessage`, `readMessages`, and `getCurrentOffset`.

## Project layout

```
src/main/java/org/kafka/kclone/
├── KCloneApplication.java      # Spring Boot entry point
├── broker/Broker.java          # Topic registry & high-level API
├── topic/Topic.java            # Topic → single Partition
├── topic/Partition.java        # Partition → Log
├── log/Log.java                # File-backed append/read
├── log/Message.java            # offset + payload
└── exception/                  # Log I/O failures
```

## Stack

- Spring Boot **3.4**
- Lombok, SLF4J
- Jackson (available on the classpath for JSON if you extend the API)

