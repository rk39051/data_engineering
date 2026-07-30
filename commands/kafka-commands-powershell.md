# Kafka Commands Reference (PowerShell Edition)

Complete guide to Apache Kafka command-line tools for PowerShell on Windows. All commands use correct docker-compose file paths and internal broker addresses.

---

## Bootstrap Server Configuration
```
Internal: broker-1:19092,broker-2:19093,broker-3:19094
Docker Compose File: -f docker/kafka/kafka-docker-compose.yaml
Broker Containers: broker-1, broker-2, broker-3
```

---

## Table of Contents
1. [Broker & Cluster Management](#broker--cluster-management)
2. [Topic Operations](#topic-operations)
3. [Producer Commands](#producer-commands)
4. [Consumer Commands](#consumer-commands)
5. [Configuration & Administration](#configuration--administration)
6. [Monitoring & Diagnostics](#monitoring--diagnostics)
7. [Log Operations](#log-operations)
8. [Troubleshooting Commands](#troubleshooting-commands)

---

## Broker & Cluster Management

### Start/Stop Kafka Cluster
```powershell
# Start Kafka cluster
docker-compose -f docker/kafka/kafka-docker-compose.yaml up -d

# Start PostgreSQL
docker-compose -f docker/postgresql/postgresql-docker-compose.yaml up -d

# View Kafka services status
docker-compose -f docker/kafka/kafka-docker-compose.yaml ps

# View Kafka logs
docker-compose -f docker/kafka/kafka-docker-compose.yaml logs -f broker-1

# Stop Kafka cluster
docker-compose -f docker/kafka/kafka-docker-compose.yaml down
```

### Check Broker Status
```powershell
# Get broker info from KRaft metadata
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094

# Describe cluster (shows brokers, controller)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-metadata.sh --snapshot /var/lib/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log --print
```

---

## Topic Operations

### Create a Topic
```powershell
# Create topic with default partitions and replication factor
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --create --topic my-topic --partitions 3 --replication-factor 3

# Create topic with custom configuration (retention)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --create --topic my-topic-compact --partitions 3 --replication-factor 3 --config retention.ms=604800000 --config cleanup.policy=compact

# Create topic with minimum in-sync replicas (ISR)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --create --topic my-topic-critical --partitions 3 --replication-factor 3 --config min.insync.replicas=2
```

### List All Topics
```powershell
# List topics
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list

# List with detailed info
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list --under-replicated-partitions

# List topics with internal topics included
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list --include-internal
```

### Describe Topic
```powershell
# Describe single topic
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic my-topic

# Describe all topics
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe

# Show topic configuration details
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --entity-type topic --entity-name my-topic
```

### Alter Topic Configuration
```powershell
# Increase partitions
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --alter --topic my-topic --partitions 5

# Modify retention policy (7 days in milliseconds)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --alter --entity-type topic --entity-name my-topic --add-config retention.ms=604800000

# Set compression type
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --alter --entity-type topic --entity-name my-topic --add-config compression.type=snappy
```

### Delete Topic
```powershell
# Delete topic (must enable delete.topic.enable in broker config)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --delete --topic my-topic
```

---

## Producer Commands

### Console Producer (Text Messages)
```powershell
# Start interactive producer
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic

# Type messages and press Ctrl+D to exit
```

### Console Producer with Key-Value
```powershell
# Producer with key separator
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property parse.key=true --property key.separator=:

# Format: key:value
# Example:
# 1:{"emp_id": 1, "name": "John"}
# 2:{"emp_id": 2, "name": "Jane"}
```

### Producer with Custom Properties
```powershell
# Producer with acknowledgment settings (acks=all for high reliability)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --producer-property acks=all --producer-property compression.type=snappy

# Producer with batch tuning
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --producer-property batch.size=32768 --producer-property linger.ms=10
```

### Producer from File
```powershell
# Send messages from file
Get-Content messages.json | docker-compose -f docker/kafka/kafka-docker-compose.yaml exec -T broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic

# With employee data
Get-Content input_data/employees.json | docker-compose -f docker/kafka/kafka-docker-compose.yaml exec -T broker-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic
```

---

## Consumer Commands

### Console Consumer (Read Messages)
```powershell
# Read from beginning of topic
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --from-beginning

# Read from latest messages (real-time)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic
```

### Consumer with Display Options
```powershell
# Consumer with key display
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property print.key=true --property key.separator=: --from-beginning

# Consumer with timestamp display
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property print.timestamp=true --from-beginning

# Consumer with partition info
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property print.partition=true --from-beginning
```

### Consumer with Offset Control
```powershell
# Read from specific offset
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --partition 0 --offset 10

# Read last N messages
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --partition 0 --offset -10
```

### Consumer with Consumer Group
```powershell
# Create/join consumer group
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --group emp-consumer-group --from-beginning

# Consumer group with offset reset to earliest
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --group emp-consumer-group --reset-offsets --to-earliest
```

### Consumer with JSON Filtering (Requires jq)
```powershell
# Pretty print JSON messages
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property print.key=true --from-beginning | jq '.'

# Filter JSON messages (salary > 50000)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --from-beginning | jq 'select(.salary > 50000)'
```

---

## Configuration & Administration

### Consumer Group Management
```powershell
# List all consumer groups
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list

# Describe consumer group
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --group emp-consumer-group

# Show consumer group members
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --group emp-consumer-group --members

# Detailed member info
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --group emp-consumer-group --members --verbose
```

### Reset Consumer Group Offset
```powershell
# Reset to earliest
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group emp-consumer-group --reset-offsets --to-earliest --topic my-topic --execute

# Reset to latest
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group emp-consumer-group --reset-offsets --to-latest --topic my-topic --execute

# Reset to specific offset
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group emp-consumer-group --reset-offsets --to-offset 100 --topic my-topic --partition 0 --execute
```

### Delete Consumer Group
```powershell
# Delete consumer group (must have no active members)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --delete --group emp-consumer-group
```

### Broker Configuration
```powershell
# Describe broker configuration
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --entity-type broker --entity-name 4

# Alter broker configuration (e.g., retention)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --alter --entity-type broker --entity-name 4 --add-config log.retention.hours=168
```

---

## Monitoring & Diagnostics

### Check Replication Status
```powershell
# Show under-replicated partitions
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --under-replicated-partitions

# Check partition replicas for specific topic
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic my-topic
```

### Cluster Metadata
```powershell
# Check cluster metadata
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-cluster.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 cluster-info

# Get broker API versions
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094
```

### Topic Metrics
```powershell
# Get topic log size and message count
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic-list my-topic

# Check all topics log size
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-log-dirs.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe
```

### Monitor Consumer Lag
```powershell
# Get consumer lag for consumer group
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group emp-consumer-group --describe

# Monitor in loop (every 5 seconds)
while ($true) { docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group emp-consumer-group --describe; Start-Sleep -Seconds 5; }
```

---

## Log Operations

### Inspect Log Segments
```powershell
# Find log segment files
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 find /var/lib/kafka-logs -name "*.log" -type f

# Get log segment info
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-dump-log.sh --files /var/lib/kafka-logs/my-topic-0/00000000000000000000.log --print-data-log
```

---

## Troubleshooting Commands

### Verify Connection
```powershell
# Test broker connectivity
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094

# Test consumer connectivity (read 1 message with 5 second timeout)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --max-messages 1 --from-beginning --timeout-ms 5000
```

### Check Partition Leaders
```powershell
# Verify partition leaders
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic my-topic --under-replicated-partitions

# Get full partition assignment
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic my-topic
```

### Message Count & Offsets
```powershell
# Get min and max offset for partition
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic

# Get total message count
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --time -1
```

### Replica & ISR Status
```powershell
# Check in-sync replicas (ISR)
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic my-topic
```

### Check Broker Logs
```powershell
# View Kafka broker logs (follow mode)
docker-compose -f docker/kafka/kafka-docker-compose.yaml logs -f broker-1

# View last 100 lines
docker-compose -f docker/kafka/kafka-docker-compose.yaml logs broker-1 --tail 100

# View logs from specific time
docker-compose -f docker/kafka/kafka-docker-compose.yaml logs broker-1 --since "2024-01-14"
```

---

## Performance Testing

### Producer Performance Test
```powershell
# Basic performance test
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --num-records 100000 --record-size 1024 --throughput 10000 --producer-props acks=all

# Measure producer throughput
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-producer-perf-test.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --num-records 1000 --record-size 512
```

### Consumer Performance Test
```powershell
# Single-threaded consumer test
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --messages 100000 --threads 1

# Multi-threaded consumer test
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-perf-test.sh --bootstrap-servers broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --messages 1000000 --threads 4
```

---

## Container Access

### Access Broker Shell
```powershell
# Access broker-1 shell
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /bin/bash

# Access broker-2 shell
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-2 /bin/bash

# Access broker-3 shell
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-3 /bin/bash
```

### Access PostgreSQL
```powershell
# Access PostgreSQL shell
docker-compose -f docker/postgresql/postgresql-docker-compose.yaml exec postgres psql -U admin -d employee_db

# View PostgreSQL logs
docker-compose -f docker/postgresql/postgresql-docker-compose.yaml logs -f postgres
```

---

## Quick Reference Cheat Sheet

| Task | Command |
|------|---------|
| List topics | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list` |
| Create topic | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --create --topic [name] --partitions 3 --replication-factor 3` |
| Describe topic | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --topic [name]` |
| List consumer groups | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --list` |
| Describe consumer group | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --describe --group [name]` |
| Get consumer lag | `docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --group [name] --describe` |

---

## Important Notes

### Bootstrap Server
- **Internal (Docker):** `broker-1:19092,broker-2:19093,broker-3:19094`
- Used when running commands inside containers
- Different from external ports (29092, 29093, 29094)

### Docker Compose File
- Always use: `-f docker/kafka/kafka-docker-compose.yaml`
- Kafka containers: `broker-1`, `broker-2`, `broker-3` (use any one for commands)

### PowerShell Syntax
- Use backtick (`) for line continuation, NOT backslash (\)
- Single-line commands are simpler in PowerShell
- Examples in this guide are ready to copy-paste

### Command Patterns
- All broker names are: `broker-1:19092`, `broker-2:19093`, `broker-3:19094`
- Full kafka script path: `/opt/kafka/bin/kafka-[script].sh`
- Bootstrap server flag: `--bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094`

---

## Tips & Tricks

### Alias for Long Commands (PowerShell)
```powershell
# Create alias for frequently used commands
$composePath = "docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1"
$bootstrap = "--bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094"

# Use like: & $composePath /opt/kafka/bin/kafka-topics.sh $bootstrap --list
```

### Save Commands to a Script
```powershell
# Create a kafkactl.ps1 script with your most-used commands
# Then call: ./kafkactl.ps1 -action list-topics
```

### Monitor Topic in Real-Time
```powershell
# Read messages as they arrive
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --property print.timestamp=true --property print.key=true
```

### Export Topics to File
```powershell
# Export all messages from topic to file
docker-compose -f docker/kafka/kafka-docker-compose.yaml exec broker-1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:19092,broker-2:19093,broker-3:19094 --topic my-topic --from-beginning | Out-File -FilePath "my-topic-export.txt"
```

---

## Troubleshooting Guide

### "Connection refused"
- ✓ Check if containers are running: `docker-compose -f docker/kafka/kafka-docker-compose.yaml ps`
- ✓ Use internal broker names: `broker-1:19092` (not `localhost:9092`)
- ✓ All three brokers must be up

### "Container not found"
- ✓ Use correct container name: `broker-1`, `broker-2`, or `broker-3` (not `kafka`)
- ✓ Use correct compose file: `-f docker/kafka/kafka-docker-compose.yaml`

### "Topic not found"
- ✓ List topics first: `... --list`
- ✓ Check spelling of topic name
- ✓ Verify topic exists with: `... --describe --topic [name]`

### PowerShell Errors
- ✓ Use backticks for line breaks, not backslashes
- ✓ Copy commands as single line if unsure
- ✓ Use `Out-File` instead of `>` redirection for file operations

