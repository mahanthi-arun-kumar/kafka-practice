const fs = require("fs");
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;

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

async function listExistingTopics(config) {
  const kafka = new Kafka(config);
  const admin = kafka.admin();

  try {
    await admin.connect();
    console.log("✅ Admin client connected successfully");

    const topics = await admin.listTopics();
    console.log("\n📋 Existing topics in your Confluent Cloud cluster:");
    console.log("================================================");

    if (topics.length === 0) {
      console.log("No topics found");
    } else {
      topics.forEach((topic, index) => {
        console.log(`${index + 1}. ${topic}`);
      });
    }

    return topics;
  } catch (error) {
    console.error("❌ Error listing topics:", error);
    throw error;
  } finally {
    await admin.disconnect();
    console.log("\n🔌 Admin client disconnected");
  }
}

async function createRequiredTopics(config) {
  const kafka = new Kafka(config);
  const admin = kafka.admin();

  try {
    await admin.connect();
    console.log("✅ Admin client connected for topic creation");

    // Adjusted for Confluent Cloud requirements
    const topicsToCreate = [
      {
        topic: "Subscriber-Topic",
        numPartitions: 1, // Start with 1 partition
        replicationFactor: 3, // Confluent Cloud typically requires 3
      },
      {
        topic: "Patient-Topic",
        numPartitions: 1,
        replicationFactor: 3,
      },
      {
        topic: "Case-Topic",
        numPartitions: 1,
        replicationFactor: 3,
      },
      {
        topic: "Service-Topic",
        numPartitions: 1,
        replicationFactor: 3,
      },
    ];

    console.log("\n🏗️ Attempting to create topics...");
    console.log(
      "Topics to create:",
      topicsToCreate.map((t) => t.topic)
    );

    const result = await admin.createTopics({
      topics: topicsToCreate,
      timeout: 30000,
    });

    console.log("✅ Topics created successfully!");
    console.log("Result:", result);
  } catch (error) {
    console.error("❌ Error creating topics:", error);

    // More detailed error handling
    if (error.message.includes("already exists")) {
      console.log("ℹ️  Some topics might already exist, which is fine.");
    } else if (error.message.includes("authorization")) {
      console.log(
        "🚫 Authorization error - you might not have permission to create topics"
      );
      console.log("💡 Try creating topics manually in the Confluent Cloud UI");
    } else if (error.message.includes("replication")) {
      console.log(
        "⚠️  Replication factor issue - Confluent Cloud might require different settings"
      );
    }

    throw error;
  } finally {
    await admin.disconnect();
    console.log("🔌 Admin client disconnected");
  }
}

async function main() {
  const { kafkaConfig, schemaRegistryConfig } = readConfig("client.properties");

  const args = process.argv.slice(2);
  const action = args[0] || "list";

  try {
    console.log("🔍 Confluent Cloud Topic Manager");
    console.log("================================");

    if (action === "list") {
      console.log("📋 Listing existing topics...\n");
      await listExistingTopics(kafkaConfig);

      console.log("\n💡 Usage:");
      console.log("node topic-manager.js list    # List existing topics");
      console.log("node topic-manager.js create  # Create required topics");
    } else if (action === "create") {
      console.log("🏗️ Creating required topics...\n");

      // First list existing topics
      const existingTopics = await listExistingTopics(kafkaConfig);

      const requiredTopics = [
        "Subscriber-Topic",
        "Patient-Topic",
        "Case-Topic",
        "Service-Topic",
      ];
      const missingTopics = requiredTopics.filter(
        (topic) => !existingTopics.includes(topic)
      );

      if (missingTopics.length === 0) {
        console.log("\n✅ All required topics already exist!");
      } else {
        console.log(`\n🔧 Missing topics: ${missingTopics.join(", ")}`);
        await createRequiredTopics(kafkaConfig);
      }
    } else {
      console.log("❌ Invalid action. Use 'list' or 'create'");
      process.exit(1);
    }
  } catch (error) {
    console.error("💥 Error:", error.message);
    process.exit(1);
  }
}

main();
