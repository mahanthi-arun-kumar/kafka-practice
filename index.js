const fs = require("fs");
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;
const {
  parseTextFile,
  readFieldMappingsFromSingleExcelFile,
} = require("./parser");
const {
  SchemaRegistry,
  jsonSchemas,
  avroSchemas,
} = require("./schema-registry");

function readConfig(fileName) {
  const data = fs.readFileSync(fileName, "utf8").toString().split("\n");
  const allConfig = data.reduce((config, line) => {
    const [key, value] = line.split("=");
    if (key && value) {
      config[key.trim()] = value.trim();
    }
    return config;
  }, {});

  // Separate Kafka config from Schema Registry config
  const kafkaConfig = {};
  const schemaRegistryConfig = {};

  Object.keys(allConfig).forEach((key) => {
    if (key.startsWith("schema.registry.")) {
      schemaRegistryConfig[key] = allConfig[key];
    } else {
      kafkaConfig[key] = allConfig[key];
    }
  });

  return { kafkaConfig, schemaRegistryConfig };
}

async function produce(topic, config) {
  const key = "key";
  const value = "value";

  // create a new producer instance
  const producer = new Kafka().producer(config);

  // connect the producer to the broker
  await producer.connect();

  // send a single message
  const produceRecord = await producer.send({
    topic,
    messages: [{ key, value }],
  });
  console.log(
    `\n\n Produced message to topic ${topic}: key = ${key}, value = ${value}, ${JSON.stringify(
      produceRecord,
      null,
      2
    )} \n\n`
  );

  // disconnect the producer
  await producer.disconnect();
}

async function produceSubscriberRecords(topic, config, subscriberRecords) {
  // create a new producer instance
  const producer = new Kafka().producer(config);

  try {
    // connect the producer to the broker
    await producer.connect();
    console.log("Producer connected to Kafka");

    const messages = subscriberRecords.map((subscriber, index) => ({
      key: `subscriber_${index}`,
      value: JSON.stringify(subscriber),
    }));

    // send all subscriber messages
    const produceRecord = await producer.send({
      topic,
      messages,
    });

    console.log(
      `\n\n Successfully produced ${messages.length} subscriber records to topic ${topic}`
    );
    console.log(`Produce result: ${JSON.stringify(produceRecord, null, 2)}`);

    return produceRecord;
  } catch (error) {
    console.error("Error producing messages:", error);
    throw error;
  } finally {
    // disconnect the producer
    await producer.disconnect();
    console.log("Producer disconnected");
  }
}

async function consume(topic, config) {
  // setup graceful shutdown
  const disconnect = () => {
    consumer.commitOffsets().finally(() => {
      consumer.disconnect();
    });
  };
  process.on("SIGTERM", disconnect);
  process.on("SIGINT", disconnect);

  // set the consumer's group ID, offset and initialize it
  config["group.id"] = "nodejs-group-1";
  config["auto.offset.reset"] = "earliest";
  const consumer = new Kafka().consumer(config);

  // connect the consumer to the broker
  await consumer.connect();

  // subscribe to the topic
  await consumer.subscribe({ topics: [topic] });

  // consume messages from the topic
  consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(
        `Consumed message from topic ${topic}, partition ${partition}: key = ${message.key.toString()}, value = ${message.value.toString()}`
      );
    },
  });
}

async function processTextFileToKafka(
  textFilePath,
  topic,
  config,
  excelFilePath = null
) {
  try {
    console.log(`Reading and parsing text file: ${textFilePath}`);

    let fieldMappings = null;

    // Try to read field mappings from single Excel file with multiple sheets
    if (excelFilePath && fs.existsSync(excelFilePath)) {
      console.log(`Reading field mappings from Excel file: ${excelFilePath}`);
      try {
        fieldMappings = readFieldMappingsFromSingleExcelFile(excelFilePath);

        const loadedTypes = Object.keys(fieldMappings);
        if (loadedTypes.length > 0) {
          console.log(
            "Successfully loaded field mappings for record types:",
            loadedTypes
          );
        } else {
          console.warn(
            "No field mappings were loaded from Excel file, using default mappings"
          );
          fieldMappings = null;
        }
      } catch (error) {
        console.warn(
          "Failed to read Excel file, falling back to default mappings:",
          error.message
        );
        fieldMappings = null;
      }
    } else if (excelFilePath) {
      console.warn(
        `Excel file not found: ${excelFilePath}, using default mappings`
      );
    }

    // Parse the text file with dynamic or default field mappings
    const subscriberRecords = parseTextFile(textFilePath, fieldMappings);

    console.log(`Parsed ${subscriberRecords.length} subscriber records`);

    // Log sample record for verification
    if (subscriberRecords.length > 0) {
      console.log("Sample parsed record:");
      console.log(JSON.stringify(subscriberRecords[0], null, 2));
    }

    // Produce records to Kafka
    await produceSubscriberRecords(topic, config, subscriberRecords);

    return subscriberRecords;
  } catch (error) {
    console.error("Error processing text file to Kafka:", error);
    throw error;
  }
}

// Milestone 2: Producer function for individual topic types
async function produceToTopic(topic, config, records, recordType) {
  const producer = new Kafka().producer(config);

  try {
    await producer.connect();
    console.log(`Producer connected for ${recordType} topic`);

    const messages = records.map((record, index) => ({
      key: `${recordType.toLowerCase()}_${index}_${Date.now()}`,
      value: JSON.stringify(record),
    }));

    const produceRecord = await producer.send({
      topic,
      messages,
    });

    console.log(
      `Successfully produced ${messages.length} ${recordType} records to topic ${topic}`
    );

    return produceRecord;
  } catch (error) {
    console.error(`Error producing ${recordType} messages:`, error);
    throw error;
  } finally {
    await producer.disconnect();
    console.log(`${recordType} producer disconnected`);
  }
}

// Milestone 2: Consumer function for Auth-Topic that splits data
async function consumeAndSplitData(authTopic, config) {
  // Topic configuration
  const topics = {
    subscriber: "Subscriber-Topic",
    patient: "Patient-Topic",
    case: "Case-Topic",
    service: "Service-Topic",
  };

  // Setup graceful shutdown
  let consumer;
  const disconnect = async () => {
    if (consumer) {
      try {
        await consumer.commitOffsets();
        await consumer.disconnect();
        console.log("Consumer disconnected gracefully");
      } catch (error) {
        console.error("Error during disconnect:", error);
      }
    }
    process.exit(0);
  };

  process.on("SIGTERM", disconnect);
  process.on("SIGINT", disconnect);

  // Configure consumer
  const consumerConfig = { ...config };
  consumerConfig["group.id"] = "data-splitter-group";
  consumerConfig["auto.offset.reset"] = "earliest";

  consumer = new Kafka().consumer(consumerConfig);

  try {
    // Connect consumer
    await consumer.connect();
    console.log("Consumer connected to Kafka");

    // Subscribe to Auth-Topic
    await consumer.subscribe({ topics: [authTopic] });
    console.log(`Subscribed to ${authTopic}`);

    // Start consuming messages
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          console.log(
            `\nConsumed message from ${topic}, partition ${partition}`
          );
          console.log(`Message key: ${message.key?.toString()}`);

          // Parse the consumed message
          const messageValue = message.value.toString();
          const healthRecord = JSON.parse(messageValue);

          console.log("Parsed health record structure:");
          console.log(`- Has Subscriber: ${!!healthRecord.Subscriber}`);
          console.log(`- Has Patient: ${!!healthRecord.Patient}`);
          console.log(`- Has Case: ${!!healthRecord.Case}`);
          console.log(`- Has Service: ${!!healthRecord.Service}`);

          // Extract individual objects and produce to respective topics
          const promises = [];

          // Extract and produce Subscriber data
          if (
            healthRecord.Subscriber &&
            Object.keys(healthRecord.Subscriber).length > 0
          ) {
            console.log("Processing Subscriber data...");
            promises.push(
              produceToTopic(
                topics.subscriber,
                config,
                [healthRecord.Subscriber],
                "Subscriber"
              )
            );
          }

          // Extract and produce Patient data
          if (
            healthRecord.Patient &&
            Object.keys(healthRecord.Patient).length > 0
          ) {
            console.log("Processing Patient data...");
            promises.push(
              produceToTopic(
                topics.patient,
                config,
                [healthRecord.Patient],
                "Patient"
              )
            );
          }

          // Extract and produce Case data
          if (healthRecord.Case && Object.keys(healthRecord.Case).length > 0) {
            console.log("Processing Case data...");
            promises.push(
              produceToTopic(topics.case, config, [healthRecord.Case], "Case")
            );
          }

          // Extract and produce Service data
          if (
            healthRecord.Service &&
            Object.keys(healthRecord.Service).length > 0
          ) {
            console.log("Processing Service data...");
            promises.push(
              produceToTopic(
                topics.service,
                config,
                [healthRecord.Service],
                "Service"
              )
            );
          }

          // Wait for all productions to complete
          await Promise.all(promises);
          console.log(
            "Successfully split and produced all data to respective topics\n"
          );
        } catch (error) {
          console.error("Error processing message:", error);
          console.error("Message value:", message.value?.toString());
        }
      },
    });
  } catch (error) {
    console.error("Error in consumer setup:", error);
    throw error;
  }
}

// Milestone 2: Function to create topics if they don't exist
async function createTopicsIfNotExist(config) {
  const kafka = new Kafka(config);
  const admin = kafka.admin();

  try {
    await admin.connect();
    console.log("Admin client connected");

    const topics = [
      { topic: "Subscriber-Topic", numPartitions: 1, replicationFactor: 3 },
      { topic: "Patient-Topic", numPartitions: 1, replicationFactor: 3 },
      { topic: "Case-Topic", numPartitions: 1, replicationFactor: 3 },
      { topic: "Service-Topic", numPartitions: 1, replicationFactor: 3 },
    ];

    // Get existing topics
    const existingTopics = await admin.listTopics();
    console.log("Existing topics:", existingTopics);

    // Filter out topics that already exist
    const topicsToCreate = topics.filter(
      (topic) => !existingTopics.includes(topic.topic)
    );

    if (topicsToCreate.length > 0) {
      console.log(
        "Creating topics:",
        topicsToCreate.map((t) => t.topic)
      );
      await admin.createTopics({
        topics: topicsToCreate,
        timeout: 30000,
      });
      console.log("Topics created successfully");
    } else {
      console.log("All required topics already exist");
    }
  } catch (error) {
    console.error("Error managing topics:", error);

    // More helpful error messages
    if (error.message.includes("authorization")) {
      console.log(
        "💡 Authorization error - you might need to create topics manually in Confluent Cloud UI"
      );
    } else if (error.message.includes("already exists")) {
      console.log("ℹ️  Some topics already exist, continuing...");
    }
  } finally {
    await admin.disconnect();
    console.log("Admin client disconnected");
  }
}

// Initialize Schema Registry
let schemaRegistry;

async function initializeSchemaRegistry(config) {
  if (!schemaRegistry) {
    // Pass the entire config object to SchemaRegistry constructor
    schemaRegistry = new SchemaRegistry(config);

    // Auto-register schemas for all data types
    await schemaRegistry.autoRegisterSchemas();
  }
  return schemaRegistry;
}

// Helper function to ensure schema exists before production
async function ensureSchemaExists(registry, schemaName) {
  const subject = `${schemaName}-Topic-value`;

  try {
    await registry.getSchema(subject);
    console.log(`✅ Schema ${subject} exists and is accessible`);
    return true;
  } catch (error) {
    console.warn(`⚠️  Schema ${subject} not found, attempting to register...`);

    try {
      // Manual retry registration using the new registerSchema method
      if (!avroSchemas[schemaName]) {
        throw new Error(`Schema definition not found for ${schemaName}`);
      }

      for (let attempt = 1; attempt <= 3; attempt++) {
        try {
          console.log(
            `🔄 Attempt ${attempt}/3 to register ${schemaName} schema...`
          );

          const result = await registry.registerSchema(subject, schemaName);
          console.log(
            `✅ Successfully registered ${schemaName} schema on attempt ${attempt}`
          );
          return true;
        } catch (registrationError) {
          console.error(
            `❌ Attempt ${attempt} failed for ${schemaName}:`,
            registrationError.message
          );

          if (attempt === 3) {
            console.error(
              `💥 Failed to register ${schemaName} schema after 3 attempts`
            );
            return false;
          }

          // Wait before retrying
          const delay = attempt * 1000;
          console.log(`⏳ Waiting ${delay}ms before retry...`);
          await new Promise((resolve) => setTimeout(resolve, delay));
        }
      }
    } catch (registrationError) {
      console.error(
        `❌ Failed to register ${schemaName} schema:`,
        registrationError.message
      );
      return false;
    }
  }
}

// Milestone 3: Enhanced producer function with schema validation
async function produceToTopicWithSchema(topic, config, records, recordType) {
  const producer = new Kafka().producer(config);

  try {
    await producer.connect();
    console.log(
      `Producer connected for ${recordType} topic with schema validation`
    );

    // Initialize schema registry
    const registry = await initializeSchemaRegistry(config);

    // Ensure schema exists before processing records
    const schemaAvailable = await ensureSchemaExists(registry, recordType);

    const messages = [];

    for (let index = 0; index < records.length; index++) {
      const record = records[index];

      try {
        if (!schemaAvailable) {
          console.warn(
            `⚠️  Schema not available for ${recordType}, falling back to basic validation`
          );

          // Fallback: use local validation only
          registry.validateData(record, recordType);

          messages.push({
            key: `${recordType.toLowerCase()}_${index}_${Date.now()}`,
            value: JSON.stringify(record), // Simple JSON serialization
          });

          console.log(
            `✅ ${recordType} record ${
              index + 1
            } validated locally (no schema registry)`
          );
          continue;
        }

        // If schema is available, use full schema validation and serialization
        const subject = `${recordType}-Topic-value`;
        const serializedValue = await registry.serialize(
          record,
          recordType,
          subject
        );

        messages.push({
          key: `${recordType.toLowerCase()}_${index}_${Date.now()}`,
          value: serializedValue,
        });

        console.log(
          `✅ ${recordType} record ${
            index + 1
          } validated and serialized with schema`
        );
      } catch (validationError) {
        console.error(
          `❌ Validation failed for ${recordType} record ${index + 1}:`,
          validationError.message
        );

        // Get detailed validation errors
        const errors = registry.getValidationErrors(record, recordType);
        if (errors.length > 0) {
          console.error("Validation errors:", errors);
        }

        // Skip invalid records or throw error based on your requirements
        console.warn(`⚠️  Skipping invalid ${recordType} record ${index + 1}`);
        continue;
      }
    }

    if (messages.length === 0) {
      console.warn(`⚠️  No valid ${recordType} records to produce`);
      return null;
    }

    const produceRecord = await producer.send({
      topic,
      messages,
    });

    console.log(
      `✅ Successfully produced ${messages.length} validated ${recordType} records to topic ${topic}`
    );

    return produceRecord;
  } catch (error) {
    console.error(`❌ Error producing ${recordType} messages:`, error);
    throw error;
  } finally {
    await producer.disconnect();
    console.log(`${recordType} producer disconnected`);
  }
}

// Milestone 3: Enhanced consumer function with schema validation
async function consumeAndSplitDataWithSchema(authTopic, config) {
  // Topic configuration
  const topics = {
    subscriber: "Subscriber-Topic",
    patient: "Patient-Topic",
    case: "Case-Topic",
    service: "Service-Topic",
  };

  // Setup graceful shutdown
  let consumer;
  const disconnect = async () => {
    if (consumer) {
      try {
        await consumer.commitOffsets();
        await consumer.disconnect();
        console.log("Consumer disconnected gracefully");
      } catch (error) {
        console.error("Error during disconnect:", error);
      }
    }
    process.exit(0);
  };

  process.on("SIGTERM", disconnect);
  process.on("SIGINT", disconnect);

  // Configure consumer
  const consumerConfig = { ...config };
  consumerConfig["group.id"] = "data-splitter-group-with-schema";
  consumerConfig["auto.offset.reset"] = "earliest";

  consumer = new Kafka().consumer(consumerConfig);

  try {
    // Initialize schema registry
    const registry = await initializeSchemaRegistry(config);

    // Connect consumer
    await consumer.connect();
    console.log("Consumer connected to Kafka with schema validation");

    // Subscribe to Auth-Topic
    await consumer.subscribe({ topics: [authTopic] });
    console.log(`Subscribed to ${authTopic}`);

    // Start consuming messages
    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          console.log(
            `\nConsumed message from ${topic}, partition ${partition}`
          );
          console.log(`Message key: ${message.key?.toString()}`);

          // Parse the consumed message (assuming it's still in the old format from Milestone 1)
          const messageValue = message.value.toString();
          const healthRecord = JSON.parse(messageValue);

          console.log("Parsed health record structure:");
          console.log(`- Has Subscriber: ${!!healthRecord.Subscriber}`);
          console.log(`- Has Patient: ${!!healthRecord.Patient}`);
          console.log(`- Has Case: ${!!healthRecord.Case}`);
          console.log(`- Has Service: ${!!healthRecord.Service}`);

          // Extract individual objects and produce to respective topics with schema validation
          const promises = [];

          // Extract and produce Subscriber data with schema validation
          if (
            healthRecord.Subscriber &&
            Object.keys(healthRecord.Subscriber).length > 0
          ) {
            console.log("Processing Subscriber data with schema validation...");
            promises.push(
              produceToTopicWithSchema(
                topics.subscriber,
                config,
                [healthRecord.Subscriber],
                "Subscriber"
              )
            );
          }

          // Extract and produce Patient data with schema validation
          if (
            healthRecord.Patient &&
            Object.keys(healthRecord.Patient).length > 0
          ) {
            console.log("Processing Patient data with schema validation...");
            promises.push(
              produceToTopicWithSchema(
                topics.patient,
                config,
                [healthRecord.Patient],
                "Patient"
              )
            );
          }

          // Extract and produce Case data with schema validation
          if (healthRecord.Case && Object.keys(healthRecord.Case).length > 0) {
            console.log("Processing Case data with schema validation...");
            promises.push(
              produceToTopicWithSchema(
                topics.case,
                config,
                [healthRecord.Case],
                "Case"
              )
            );
          }

          // Extract and produce Service data with schema validation
          if (
            healthRecord.Service &&
            Object.keys(healthRecord.Service).length > 0
          ) {
            console.log("Processing Service data with schema validation...");
            promises.push(
              produceToTopicWithSchema(
                topics.service,
                config,
                [healthRecord.Service],
                "Service"
              )
            );
          }

          // Wait for all productions to complete
          const results = await Promise.allSettled(promises);

          // Check results
          const successful = results.filter(
            (result) => result.status === "fulfilled"
          );
          const failed = results.filter(
            (result) => result.status === "rejected"
          );

          console.log(
            `✅ Successfully processed ${successful.length} data types`
          );
          if (failed.length > 0) {
            console.error(`❌ Failed to process ${failed.length} data types`);
            failed.forEach((failure, index) => {
              console.error(`Failure ${index + 1}:`, failure.reason.message);
            });
          }
        } catch (error) {
          console.error("Error processing message:", error);
          console.error("Message value:", message.value?.toString());
        }
      },
    });
  } catch (error) {
    console.error("Error in consumer setup:", error);
    throw error;
  }
}

async function main() {
  const { kafkaConfig, schemaRegistryConfig } = readConfig("client.properties");
  const authTopic = "topic_0";
  const textFilePath = "data.txt";
  const excelFilePath = "HealthRecordMapping.xlsx"; // Single Excel file with multiple sheets

  try {
    console.log(
      "🚀 Starting Complete Health Records Processing Pipeline with Schema Validation"
    );
    console.log(
      "============================================================================="
    );

    // MILESTONE 1: Parse and produce to Auth-Topic
    console.log("\n📋 MILESTONE 1: Parse and produce to Auth-Topic");
    console.log("------------------------------------------------");

    await processTextFileToKafka(
      textFilePath,
      authTopic,
      kafkaConfig,
      excelFilePath
    );

    console.log("✅ Milestone 1 completed successfully!");
    console.log("   - Health records parsed and produced to Auth-Topic");

    // Wait a moment for messages to be available
    console.log("\n⏳ Waiting 3 seconds before starting Milestone 2...");
    await new Promise((resolve) => setTimeout(resolve, 3000));

    // MILESTONE 2 & 3: Split data to respective topics with schema validation
    console.log(
      "\n🔄 MILESTONE 2 & 3: Split data to respective topics with Schema Validation"
    );
    console.log(
      "--------------------------------------------------------------------------"
    );

    // Create topics if they don't exist
    await createTopicsIfNotExist(kafkaConfig);

    // Initialize Schema Registry
    console.log("\n📋 Initializing Schema Registry...");
    await initializeSchemaRegistry(schemaRegistryConfig);

    // Start consuming from Auth-Topic and splitting data with schema validation
    console.log(
      `\nStarting to consume from ${authTopic} and split data with schema validation...`
    );
    console.log(
      "Press Ctrl+C to stop the consumer when processing is complete.\n"
    );

    await consumeAndSplitDataWithSchema(authTopic, kafkaConfig);
  } catch (error) {
    console.error("❌ Error in pipeline:", error);
    process.exit(1);
  }
}

main();
