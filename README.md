# Kafka Avro Schema Enabled Project

This is a Kafka Avro Schema Enabled Project repository. 
This is a sample producer application to demonstrate the use of Avro Schema Registry
with Kafka in a Spring Boot application. Refer: [https://github.com/rejinatl/kafka-debezium-connector-config) for the infrastructure guide to create
Kafka cluster and Schema Registry.

## Architecture Overview
- **Kafka Cluster**: Durable distributed event streaming platform
- **Avro Schemas**: Standardized data serialization format
- **Schema Registry**: Confluent Schema Registry for schema evolution management

## Directory Structure
```
src/
├── main/              -> Core application source code
│   ├── java/          -> Java package directory
│   ├── resources/     -> Configuration files and Avro schemas
│   │   ├── application.yml
│   │   └── avro/
│   │       └── OrderEvent.avsc
│   └── resources/
├── test/              -> Test cases
```

## Key Files
1. **`pom.xml`** - Maven project configuration with Avro plugin and dependencies.
2. **`src/main/resources/application.yml`** - Configuration for Kafka bootstrap servers and schema registry.
3. **`OrderEvent.avsc`** - Avro schema defining the structure of order events.
4. **`OrderEvent.java`** (generated) - Auto-generated Avro Java class for serialization/deserialization.
5. **Kafka Producer Classes** - Implement message sending with Avro and JSON formats.

## Avro Integration & Schema Management
- **Schema Definition (`OrderEvent.avsc`)**:
  - Fields: `id` (Long), `orderNumber` (String), `status` (String), `description` (String), `amount` (String), `currency` (String).
  - Documentation comments (`doc`) are included for each field.
- **Auto‑Generated Java Class**:
  - Located at `src/main/java/com/kraft/kafka/generated/OrderEvent.java`.
  - Handles binary encoding/decoding (`toByteBuffer`, `fromByteBuffer`) and provides a builder pattern.
  - **Never edit this file directly**—changes should be made in the schema file and regenerated.
- **Maven Avro Plugin**:
  - Compiles schemas from `src/main/resources/avro/` into Java classes during the `generate-sources` phase.
  - Enables builder generation (`<createBuilder>true</createBuilder>`).
- **Kafka Serialization**:
  - Uses `KafkaAvroSerializer` to send Avro‑encoded messages.
  - Schema Registry URL is configured at `http://localhost:8081`.

## Code Implementation Highlights
- **Producer Logic** (`KOrderEventMessageProducer`):
  - Sends both Avro (`OrderEvent`) and optional JSON messages.
  - Logs successful delivery with partition and offset.
  - Uses two `KafkaTemplate` beans: one for Avro and one for generic serialization.
- **Error Handling**:
  - Custom `DefaultErrorHandler` with `DeadLetterPublishingRecoverer` routes failed messages to a DLQ.
- **Schema Evolution**:
  - Avro supports backward/forward compatibility; update the schema in `avro/` and re‑run the Maven plugin to generate new classes.

## Configuration Details
- **Kafka Bootstrap Servers**: `localhost:9094, localhost:9095, localhost:9096`
- **Schema Registry URL**: `http://localhost:8081`
- **Logging Levels**: Configured for `org.springframework.kafka` and `org.apache.kafka`.

## Testing & Validation
1. **Unit Tests** – Verify Avro serialization/deserialization and Kafka message flow.
2. **Schema Registry Tests** – Register new schema versions and test compatibility.
3. **End‑to‑End Integration** – Deploy locally and produce/consume messages using `kafka-topics` and `kafka-console-consumer`.

## Troubleshooting Avro
- **Serialization Errors**: Ensure the schema version matches what’s registered in the registry.
- **Schema Compatibility Issues**: Use `avro-tools` or Confluent CLI to check compatibility before publishing.
- **Common Pitfalls**:
  - Editing generated Java classes directly.
  - Mismatched field types across schema versions.

## Enhancements for Future Development
- **Schema Documentation**: Expand `doc` fields to include data types, allowed enums, and examples.
- **Schema Versioning Strategy**: Adopt semantic versioning and maintain a changelog.
- **Additional Schema Examples**: Add more `.avsc` files for other domain events.
- **CI/CD Integration**: Automate schema validation and publishing steps in the pipeline.
- **Performance Optimization**: Benchmark Avro vs. JSON payloads and tune buffer settings.

---

**Getting Started**
```bash
# Clone the repository
git clone https://github.com/your-username/kafka-avro-schema-project.git

# Navigate to the project directory
cd kafka-avro-schema-project

# Build and package the project (includes Avro schema generation)
./mvnw clean package

# Run the application
java -jar target/kafka-avro-schema-project-0.0.1-SNAPSHOT.jar
```

Explore the `src/main/resources/avro/` directory to modify schemas, and the generated classes under `src/main/java/com/kraft/kafka/generated/` will be updated automatically.

---

**Contributing**
1. Fork the repository.
2. Create a feature branch (`git checkout -b feature/your-feature`).
3. Commit changes with descriptive messages.
4. Open a pull request.
5. Ensure all tests pass and schema validation succeeds.

**Monitoring & Operations**
- **Kafka Connect Metrics**: `curl http://localhost:8083/connectors`
- **Schema Registry Metrics**: `curl http://localhost:8081/metrics`
- **Application Logs**: `java -jar target/...jar --info`

Happy coding! 🚀