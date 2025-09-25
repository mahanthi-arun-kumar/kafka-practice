const fs = require("fs");
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;
const { SchemaRegistry } = require("./schema-registry");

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

// Consumer function for individual topics
async function consumeFromTopic(topic, config, maxMessages = 10) {
  let consumer;
  let messageCount = 0;
  const messages = [];

  const disconnect = async () => {
    if (consumer) {
      try {
        await consumer.commitOffsets();
        await consumer.disconnect();
        console.log(`Consumer for ${topic} disconnected gracefully`);
      } catch (error) {
        console.error("Error during disconnect:", error);
      }
    }
  };

  // Configure consumer
  const consumerConfig = { ...config };
  consumerConfig["group.id"] = `${topic}-test-consumer-${Date.now()}`;
  consumerConfig["auto.offset.reset"] = "earliest";

  consumer = new Kafka().consumer(consumerConfig);

  try {
    await consumer.connect();
    console.log(`Consumer connected to ${topic}`);

    await consumer.subscribe({ topics: [topic] });
    console.log(`Subscribed to ${topic}`);

    console.log(`\n=== Consuming from ${topic} ===`);

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          messageCount++;
          const key = message.key?.toString() || "null";
          const value = message.value.toString();
          const parsedValue = JSON.parse(value);

          console.log(`\nMessage ${messageCount}:`);
          console.log(`  Key: ${key}`);
          console.log(`  Value: ${JSON.stringify(parsedValue, null, 2)}`);
          console.log(`  Partition: ${partition}`);
          console.log(`  Offset: ${message.offset}`);

          messages.push({
            key,
            value: parsedValue,
            partition,
            offset: message.offset.toString(),
          });

          // Stop after maxMessages
          if (messageCount >= maxMessages) {
            console.log(
              `\nReached maximum ${maxMessages} messages, stopping consumer...`
            );
            await disconnect();
            return;
          }
        } catch (error) {
          console.error("Error processing message:", error);
          console.error("Raw message value:", message.value?.toString());
        }
      },
    });
  } catch (error) {
    console.error(`Error consuming from ${topic}:`, error);
    await disconnect();
  }

  return messages;
}

// Enhanced consumer function with schema validation
async function consumeFromTopicWithSchema(topic, config, maxMessages = 10) {
  let consumer;
  let messageCount = 0;
  const messages = [];

  const disconnect = async () => {
    if (consumer) {
      try {
        await consumer.commitOffsets();
        await consumer.disconnect();
        console.log(`Consumer for ${topic} disconnected gracefully`);
      } catch (error) {
        console.error("Error during disconnect:", error);
      }
    }
  };

  // Configure consumer
  const consumerConfig = { ...config };
  consumerConfig["group.id"] = `${topic}-schema-test-consumer-${Date.now()}`;
  consumerConfig["auto.offset.reset"] = "earliest";

  consumer = new Kafka().consumer(consumerConfig);

  try {
    // Initialize schema registry
    const schemaRegistry = new SchemaRegistry({});
    await schemaRegistry.autoRegisterSchemas();

    await consumer.connect();
    console.log(`Consumer with schema validation connected to ${topic}`);

    await consumer.subscribe({ topics: [topic] });
    console.log(`Subscribed to ${topic}`);

    console.log(`\n=== Consuming from ${topic} with Schema Validation ===`);

    // Determine schema type based on topic name
    const schemaTypeMap = {
      "Subscriber-Topic": "Subscriber",
      "Patient-Topic": "Patient",
      "Case-Topic": "Case",
      "Service-Topic": "Service",
    };

    const schemaType = schemaTypeMap[topic];
    if (!schemaType) {
      console.warn(`⚠️  No schema validation available for topic: ${topic}`);
    }

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          messageCount++;
          const key = message.key?.toString() || "null";
          const rawValue = message.value.toString();

          console.log(`\nMessage ${messageCount}:`);
          console.log(`  Key: ${key}`);
          console.log(`  Partition: ${partition}`);
          console.log(`  Offset: ${message.offset}`);

          let parsedValue;
          let validationStatus = "No validation";

          try {
            // Try to parse as schema-validated message first
            const potentialSchemaMessage = JSON.parse(rawValue);

            if (
              potentialSchemaMessage.schemaId &&
              potentialSchemaMessage.data
            ) {
              // This looks like a schema-validated message
              console.log(`  Schema ID: ${potentialSchemaMessage.schemaId}`);

              if (schemaType) {
                // Deserialize and validate with schema
                parsedValue = await schemaRegistry.deserialize(
                  rawValue,
                  schemaType
                );
                validationStatus = "✅ Valid";
              } else {
                parsedValue = potentialSchemaMessage.data;
                validationStatus = "⚠️  No schema type for validation";
              }
            } else {
              // Regular JSON message without schema validation
              parsedValue = potentialSchemaMessage;
              validationStatus = "📝 Plain JSON (no schema)";
            }
          } catch (parseError) {
            // If it's not JSON or schema validation fails
            console.error(`  Parse/Validation Error: ${parseError.message}`);
            parsedValue = rawValue;
            validationStatus = "❌ Invalid";
          }

          console.log(`  Validation: ${validationStatus}`);
          console.log(`  Value: ${JSON.stringify(parsedValue, null, 4)}`);

          messages.push({
            key,
            value: parsedValue,
            partition,
            offset: message.offset.toString(),
            validationStatus,
          });

          // Stop after maxMessages
          if (messageCount >= maxMessages) {
            console.log(
              `\nReached maximum ${maxMessages} messages, stopping consumer...`
            );
            await disconnect();
            return;
          }
        } catch (error) {
          console.error("Error processing message:", error);
          console.error("Raw message value:", message.value?.toString());
        }
      },
    });
  } catch (error) {
    console.error(`Error consuming from ${topic}:`, error);
    await disconnect();
  }

  return messages;
}

// Function to consume from all topic types
async function consumeFromAllTopics(config, maxMessagesPerTopic = 5) {
  const topics = [
    "Subscriber-Topic",
    "Patient-Topic",
    "Case-Topic",
    "Service-Topic",
  ];

  console.log("Starting to consume from all topic types...");
  console.log("===========================================");

  for (const topic of topics) {
    try {
      console.log(`\nChecking topic: ${topic}`);
      const messages = await consumeFromTopic(
        topic,
        config,
        maxMessagesPerTopic
      );

      if (messages.length === 0) {
        console.log(`No messages found in ${topic}`);
      } else {
        console.log(`Found ${messages.length} messages in ${topic}`);
      }

      // Wait a bit between topics
      await new Promise((resolve) => setTimeout(resolve, 2000));
    } catch (error) {
      console.error(`Error with topic ${topic}:`, error);
    }
  }
}

// Enhanced function to consume from all topic types with schema validation
async function consumeFromAllTopicsWithSchema(config, maxMessagesPerTopic = 5) {
  const topics = [
    "Subscriber-Topic",
    "Patient-Topic",
    "Case-Topic",
    "Service-Topic",
  ];

  console.log(
    "Starting to consume from all topic types with Schema Validation..."
  );
  console.log(
    "==================================================================="
  );

  for (const topic of topics) {
    try {
      console.log(`\nChecking topic: ${topic}`);
      const messages = await consumeFromTopicWithSchema(
        topic,
        config,
        maxMessagesPerTopic
      );

      if (messages.length === 0) {
        console.log(`No messages found in ${topic}`);
      } else {
        console.log(`Found ${messages.length} messages in ${topic}`);

        // Summary of validation results
        const validMessages = messages.filter((m) =>
          m.validationStatus.includes("✅")
        );
        const invalidMessages = messages.filter((m) =>
          m.validationStatus.includes("❌")
        );
        const plainMessages = messages.filter((m) =>
          m.validationStatus.includes("📝")
        );

        console.log(`  - Valid (schema): ${validMessages.length}`);
        console.log(`  - Plain JSON: ${plainMessages.length}`);
        console.log(`  - Invalid: ${invalidMessages.length}`);
      }

      // Wait a bit between topics
      await new Promise((resolve) => setTimeout(resolve, 2000));
    } catch (error) {
      console.error(`Error with topic ${topic}:`, error);
    }
  }
}

async function main() {
  const { kafkaConfig, schemaRegistryConfig } = readConfig("client.properties");

  // Get command line arguments
  const args = process.argv.slice(2);
  const specificTopic = args[0];
  const maxMessages = parseInt(args[1]) || 5;
  const useSchemaValidation =
    args.includes("--with-schema") || args.includes("-s");

  try {
    if (specificTopic && !specificTopic.startsWith("--")) {
      if (useSchemaValidation) {
        console.log(
          `Consuming from specific topic with schema validation: ${specificTopic}`
        );
        await consumeFromTopicWithSchema(
          specificTopic,
          kafkaConfig,
          maxMessages
        );
      } else {
        console.log(`Consuming from specific topic: ${specificTopic}`);
        await consumeFromTopic(specificTopic, kafkaConfig, maxMessages);
      }
    } else {
      if (
        useSchemaValidation ||
        specificTopic === "--with-schema" ||
        specificTopic === "-s"
      ) {
        console.log("Consuming from all topic types with schema validation...");
        await consumeFromAllTopicsWithSchema(kafkaConfig, maxMessages);
      } else {
        console.log("Consuming from all topic types...");
        await consumeFromAllTopics(kafkaConfig, maxMessages);
      }
    }
  } catch (error) {
    console.error("Error in main:", error);
    process.exit(1);
  }
}

// Export functions for external use
module.exports = {
  consumeFromTopic,
  consumeFromAllTopics,
  consumeFromTopicWithSchema,
  consumeFromAllTopicsWithSchema,
};

// Run if this file is executed directly
if (require.main === module) {
  main();
}
