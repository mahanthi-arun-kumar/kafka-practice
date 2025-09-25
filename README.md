# Confluent Cloud Node.js Kafka Client

A Node.js application that processes health records through Kafka topics with comprehensive schema validation, parsing data and splitting it into respective topic categories.

## Features

- **Milestone 1**: Parse health records from text files and produce to Auth-Topic
- **Milestone 2**: Consume from Auth-Topic and split data into respective topics:
  - Subscriber-Topic
  - Patient-Topic
  - Case-Topic
  - Service-Topic
- **Milestone 3**: Enforce schema validation with JSON Schema Registry for data quality and consistency

### Topics Created:

- **Auth-Topic** (topic_0): Initial health records
- **Subscriber-Topic**: Validated subscriber data
- **Patient-Topic**: Validated patient data
- **Case-Topic**: Validated case data
- **Service-Topic**: Validated service data

## Prerequisites

- Node.js (>=18.0.0 <23.0.0)
- Confluent Cloud Kafka cluster
- Valid `client.properties` file with Kafka configuration

## Installation

```bash
npm install
```

## Configuration

Ensure your `client.properties` file contains the necessary Kafka connection details:

```properties
bootstrap.servers=your-bootstrap-servers
security.protocol=SASL_SSL
sasl.mechanisms=PLAIN
sasl.username=your-username
sasl.password=your-password
```

## Usage

### Complete Pipeline (All Milestones)

Run the complete processing pipeline with schema validation:

```bash
npm start
```

This executes all milestones sequentially:

1. **Milestone 1**: Parse health records and produce to Auth-Topic
2. **Milestone 2**: Consume from Auth-Topic and split data
3. **Milestone 3**: Apply schema validation to all produced data

### Testing and Verification

#### Consume from Topics (without schema validation)

```bash
npm run consume-topics
```

#### Consume with Schema Validation

```bash
npm run consume-with-schema
```

#### Consume from Specific Topic with Schema Validation

```bash
node topic-consumer.js Subscriber-Topic 10 --with-schema
node topic-consumer.js Patient-Topic 5 -s
```

## Schema Validation (Milestone 3)

### JSON Schemas

The application uses JSON Schema (Draft 07) for validation with the following structure:

- **Subscriber Schema**: Validates subscriber information (MEM_ID, names, address)
- **Patient Schema**: Validates patient data (PAT_ID, demographics, plan info)
- **Case Schema**: Validates case information (case type, dates, status)
- **Service Schema**: Validates service data (service type, facility, physician)

### Schema Features

- ✅ **Auto-Registration**: Schemas are automatically registered for each data type
- ✅ **Validation**: Data is validated before being sent to Kafka
- ✅ **Serialization**: Valid data is serialized with schema metadata
- ✅ **Deserialization**: Messages are deserialized and validated on consumption
- ✅ **Error Handling**: Invalid data is logged with detailed error messages

### Schema Validation Process

1. **Producer Side**:

   - Data is validated against the appropriate JSON schema
   - Only valid data conforming to the schema is sent to Kafka
   - Invalid records are logged and skipped
   - Each message includes schema ID for consumer validation

2. **Consumer Side**:
   - Messages are deserialized using the embedded schema ID
   - Data is re-validated against the schema
   - Validation status is reported for each message

## File Structure

```
├── index.js              # Main application (All Milestones)
├── schema-registry.js     # JSON Schema validation and registry
├── topic-consumer.js      # Enhanced consumer with schema validation
├── topic-manager.js       # Topic management utilities
├── parser.js             # Text file parsing logic
├── data.txt              # Sample health records data
├── HealthRecordMapping.xlsx # Field mapping configuration
├── client.properties     # Kafka configuration
└── package.json          # Dependencies and scripts
```

## Data Flow with Schema Validation

```
Text File → Parse → Auth-Topic → Split & Validate → Individual Topics
                                       ↓
                              JSON Schema Validation
                                       ↓
                        ✅ Valid Data → Kafka Topics
                        ❌ Invalid Data → Logged & Skipped
```

## Schema Validation Examples

### Valid Data Example

```json
{
  "schemaId": 1,
  "data": {
    "CASE_NUMBER": "21307P016",
    "MEM_ID": "254379465425",
    "MEM_FIRST_NAME": "James",
    "MEM_LAST_NAME": "Simmons"
  }
}
```

### Validation Error Example

```
❌ Schema validation failed for Subscriber record 1:
Validation errors: [
  "root/MEM_ID should NOT be longer than 16 characters",
  "root missing required property CASE_NUMBER"
]
```

## Command Reference

### Basic Commands

- `npm start` - Run complete pipeline with schema validation
- `npm run pipeline` - Same as start
- `npm run consume-topics` - Test consumer without schema validation
- `npm run consume-with-schema` - Test consumer with schema validation

### Advanced Commands

```bash
# List existing topics
node topic-manager.js list

# Create required topics
node topic-manager.js create

# Consume specific topic with schema validation
node topic-consumer.js Subscriber-Topic 10 --with-schema

# Consume all topics with schema validation
node topic-consumer.js --with-schema
```

## Monitoring and Debugging

### Producer Logs

- ✅ Schema registration confirmations
- ✅ Data validation success messages
- ❌ Validation failure details with specific errors
- 📊 Production statistics per data type

### Consumer Logs

- 📋 Schema deserialization status
- ✅ Valid message indicators
- 📝 Plain JSON message detection
- ❌ Invalid message warnings with details

## Error Handling

The application provides comprehensive error handling:

1. **Schema Validation Errors**: Detailed field-level validation messages
2. **Connection Errors**: Kafka connection and topic access issues
3. **Data Format Errors**: Parsing and serialization problems
4. **Graceful Shutdown**: Proper cleanup on Ctrl+C

## Troubleshooting

### Common Issues

1. **Schema Validation Failures**

   - Check field lengths and required properties
   - Verify data format matches schema definitions
   - Review detailed error messages in logs

2. **No Schema Validation**

   - Ensure schema registry is properly initialized
   - Check that topics are using schema-validated producers

3. **Topic Access Issues**
   - Verify Confluent Cloud permissions
   - Check topic names match expected values

### Debug Commands

```bash
# Check what's in topics without schema validation
npm run consume-topics

# Compare with schema validation enabled
npm run consume-with-schema

# Check specific topic validation
node topic-consumer.js Patient-Topic 3 --with-schema
```

## Production Considerations

For production deployment, consider:

1. **Real Schema Registry**: Replace in-memory implementation with Confluent Schema Registry
2. **Schema Evolution**: Implement proper schema versioning
3. **Performance**: Optimize schema validation for high throughput
4. **Monitoring**: Add metrics for validation success/failure rates
5. **Error Handling**: Implement dead letter queues for invalid messages

## Validation Statistics

When running with schema validation, you'll see output like:

```
✅ Successfully processed 4 data types
- Valid (schema): 3 messages
- Plain JSON: 1 message
- Invalid: 0 messages
```

This comprehensive schema validation ensures data quality and consistency across your entire Kafka ecosystem!
