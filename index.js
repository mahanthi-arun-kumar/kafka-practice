const fs = require("fs");
const { Kafka } = require("@confluentinc/kafka-javascript").KafkaJS;
const {
  parseTextFile,
  readFieldMappingsFromSingleExcelFile,
} = require("./parser");

function readConfig(fileName) {
  const data = fs.readFileSync(fileName, "utf8").toString().split("\n");
  return data.reduce((config, line) => {
    const [key, value] = line.split("=");
    if (key && value) {
      config[key] = value;
    }
    return config;
  }, {});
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

async function main() {
  const config = readConfig("client.properties");
  const authTopic = "topic_0";
  const textFilePath = "data.txt";
  const excelFilePath = "HealthRecordMapping.xlsx"; // Single Excel file with multiple sheets

  try {
    // Process text file and send to Kafka with dynamic field mappings from Excel file
    await processTextFileToKafka(
      textFilePath,
      authTopic,
      config,
      excelFilePath
    );

    // Optionally consume the messages to verify
    // await consume(authTopic, config);
  } catch (error) {
    console.error("Error in main:", error);
    process.exit(1);
  }
}

main();
