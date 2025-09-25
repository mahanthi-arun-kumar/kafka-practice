const Ajv = require("ajv");
const addFormats = require("ajv-formats");
const axios = require("axios");
const fs = require("fs");

// Avro Schemas for each data type (Confluent Cloud compatible)
const avroSchemas = {
  Subscriber: {
    type: "record",
    name: "Subscriber",
    namespace: "com.healthrecords",
    fields: [
      { name: "CASE_NUMBER", type: "string" },
      { name: "MEM_ID", type: "string" },
      { name: "MEM_FIRST_NAME", type: ["null", "string"], default: null },
      { name: "MEM_MIDDLE_NAME", type: ["null", "string"], default: null },
      { name: "MEM_LAST_NAME", type: ["null", "string"], default: null },
      { name: "MEM_ADD_1", type: ["null", "string"], default: null },
      { name: "MEM_ADD_2", type: ["null", "string"], default: null },
      { name: "MEM_CITY", type: ["null", "string"], default: null },
      { name: "MEM_PIN", type: ["null", "string"], default: null },
    ],
  },

  Patient: {
    type: "record",
    name: "Patient",
    namespace: "com.healthrecords",
    fields: [
      { name: "CASE_NUMBER", type: "string" },
      { name: "PAT_ID", type: "string" },
      { name: "PAT_FIRST_NAME", type: ["null", "string"], default: null },
      { name: "PAT_MIDDLE_NAME", type: ["null", "string"], default: null },
      { name: "PAT_LAST_NAME", type: ["null", "string"], default: null },
      { name: "PAT_SEX", type: ["null", "string"], default: null },
      { name: "PAT_DOB", type: ["null", "string"], default: null },
      { name: "PAT_PLANE_TYPE", type: ["null", "string"], default: null },
      { name: "PAT_PLAN_NAME", type: ["null", "string"], default: null },
    ],
  },

  Case: {
    type: "record",
    name: "Case",
    namespace: "com.healthrecords",
    fields: [
      { name: "CASE_NUMBER", type: "string" },
      { name: "CASE_TYPE", type: ["null", "string"], default: null },
      { name: "CASE_CODE", type: ["null", "string"], default: null },
      { name: "CASE_START_DATE", type: ["null", "string"], default: null },
      { name: "CASE_END_DATE", type: ["null", "string"], default: null },
      { name: "CASE_AUTH_TYPE", type: ["null", "string"], default: null },
      { name: "CASE_STATUS", type: ["null", "string"], default: null },
    ],
  },

  Service: {
    type: "record",
    name: "Service",
    namespace: "com.healthrecords",
    fields: [
      { name: "CASE_NUMBER", type: "string" },
      { name: "SVC_ID", type: ["null", "string"], default: null },
      { name: "SVC_TYPE", type: ["null", "string"], default: null },
      { name: "SVC_CODE", type: ["null", "string"], default: null },
      { name: "SVC_FAC_ID", type: ["null", "string"], default: null },
      { name: "SVC_FAC_NAME", type: ["null", "string"], default: null },
      { name: "SVC_PHY_ID", type: ["null", "string"], default: null },
      { name: "SVC_PHY_NAME", type: ["null", "string"], default: null },
    ],
  },
};

// Keep JSON Schemas for local validation
const jsonSchemas = {
  Subscriber: {
    $schema: "http://json-schema.org/draft-07/schema#",
    title: "Subscriber",
    type: "object",
    properties: {
      CASE_NUMBER: { type: "string", maxLength: 16 },
      MEM_ID: { type: "string", maxLength: 16 },
      MEM_FIRST_NAME: { type: "string", maxLength: 16 },
      MEM_MIDDLE_NAME: { type: "string", maxLength: 16 },
      MEM_LAST_NAME: { type: "string", maxLength: 16 },
      MEM_ADD_1: { type: "string", maxLength: 16 },
      MEM_ADD_2: { type: "string", maxLength: 16 },
      MEM_CITY: { type: "string", maxLength: 16 },
      MEM_PIN: { type: "string", maxLength: 16 },
    },
    required: ["CASE_NUMBER", "MEM_ID"],
    additionalProperties: false,
  },

  Patient: {
    $schema: "http://json-schema.org/draft-07/schema#",
    title: "Patient",
    type: "object",
    properties: {
      CASE_NUMBER: { type: "string", maxLength: 16 },
      PAT_ID: { type: "string", maxLength: 16 },
      PAT_FIRST_NAME: { type: "string", maxLength: 16 },
      PAT_MIDDLE_NAME: { type: "string", maxLength: 16 },
      PAT_LAST_NAME: { type: "string", maxLength: 16 },
      PAT_SEX: { type: "string", maxLength: 16 },
      PAT_DOB: { type: "string", maxLength: 16 },
      PAT_PLANE_TYPE: { type: "string", maxLength: 16 },
      PAT_PLAN_NAME: { type: "string", maxLength: 16 },
    },
    required: ["CASE_NUMBER", "PAT_ID"],
    additionalProperties: false,
  },

  Case: {
    $schema: "http://json-schema.org/draft-07/schema#",
    title: "Case",
    type: "object",
    properties: {
      CASE_NUMBER: { type: "string", maxLength: 16 },
      CASE_TYPE: { type: "string", maxLength: 16 },
      CASE_CODE: { type: "string", maxLength: 16 },
      CASE_START_DATE: { type: "string", maxLength: 16 },
      CASE_END_DATE: { type: "string", maxLength: 16 },
      CASE_AUTH_TYPE: { type: "string", maxLength: 16 },
      CASE_STATUS: { type: "string", maxLength: 16 },
    },
    required: ["CASE_NUMBER"],
    additionalProperties: false,
  },

  Service: {
    $schema: "http://json-schema.org/draft-07/schema#",
    title: "Service",
    type: "object",
    properties: {
      CASE_NUMBER: { type: "string", maxLength: 16 },
      SVC_ID: { type: "string", maxLength: 16 },
      SVC_TYPE: { type: "string", maxLength: 16 },
      SVC_CODE: { type: "string", maxLength: 16 },
      SVC_FAC_ID: { type: "string", maxLength: 16 },
      SVC_FAC_NAME: { type: "string", maxLength: 16 },
      SVC_PHY_ID: { type: "string", maxLength: 16 },
      SVC_PHY_NAME: { type: "string", maxLength: 16 },
    },
    required: ["CASE_NUMBER"],
    additionalProperties: false,
  },
};

class SchemaRegistry {
  constructor(config) {
    this.config = config;
    this.ajv = new Ajv({ allErrors: true });
    addFormats(this.ajv);

    // Configure for Confluent Cloud Schema Registry
    this.baseUrl = config["schema.registry.url"];
    this.auth = null; // Will be set up if needed

    if (!this.baseUrl) {
      throw new Error(
        "Schema Registry URL not configured in client.properties"
      );
    }

    // Setup authentication if provided
    if (config["schema.registry.basic.auth.user.info"]) {
      const [username, password] =
        config["schema.registry.basic.auth.user.info"].split(":");
      this.auth = {
        username: username,
        password: password,
      };
    }

    // Compile JSON schemas for validation
    this.validators = {};
    Object.keys(jsonSchemas).forEach((schemaName) => {
      this.validators[schemaName] = this.ajv.compile(jsonSchemas[schemaName]);
    });

    console.log(
      `✅ Schema Registry initialized with Confluent Cloud: ${this.baseUrl}`
    );
  }

  // Register Avro schema with Confluent Cloud Schema Registry
  async registerSchema(subject, schemaName) {
    try {
      const avroSchema = avroSchemas[schemaName];
      if (!avroSchema) {
        throw new Error(`No Avro schema found for ${schemaName}`);
      }

      const schemaPayload = {
        schema: JSON.stringify(avroSchema),
        schemaType: "AVRO",
      };

      const config = {
        method: "POST",
        url: `${this.baseUrl}/subjects/${subject}/versions`,
        headers: {
          "Content-Type": "application/json",
        },
        data: schemaPayload,
      };

      // Add authentication if configured
      if (this.auth) {
        config.auth = this.auth;
      }

      const response = await axios(config);
      console.log(
        `📋 Registered Avro schema for subject: ${subject} with ID: ${response.data.id}`
      );
      return response.data;
    } catch (error) {
      if (error.response?.status === 409) {
        console.log(`ℹ️  Schema for ${subject} already exists`);
        return await this.getLatestSchema(subject);
      }
      console.error(
        `❌ Failed to register schema for ${subject}:`,
        error.response?.data || error.message
      );
      throw error;
    }
  }

  // Get latest schema for a subject
  async getLatestSchema(subject) {
    try {
      const config = {
        method: "GET",
        url: `${this.baseUrl}/subjects/${subject}/versions/latest`,
        headers: {
          "Content-Type": "application/json",
        },
      };

      if (this.auth) {
        config.auth = this.auth;
      }

      const response = await axios(config);
      return response.data;
    } catch (error) {
      console.error(
        `❌ Failed to get schema for ${subject}:`,
        error.response?.data || error.message
      );
      throw error;
    }
  }

  // Get schema by subject (updated to use Confluent Cloud)
  async getSchema(subject) {
    return await this.getLatestSchema(subject);
  }

  // Auto-register schemas for all data types
  async autoRegisterSchemas() {
    console.log(
      "🔄 Auto-registering schemas with Confluent Cloud Schema Registry..."
    );

    const results = [];

    for (const schemaName of Object.keys(avroSchemas)) {
      const subject = `${schemaName}-Topic-value`;

      try {
        console.log(`📋 Registering schema for ${schemaName}...`);
        const result = await this.registerSchema(subject, schemaName);
        results.push({ schemaName, subject, success: true, result });
        console.log(`✅ Successfully registered ${schemaName} schema`);
      } catch (error) {
        console.error(
          `❌ Failed to register schema for ${schemaName}:`,
          error.response?.data || error.message
        );
        results.push({
          schemaName,
          subject,
          success: false,
          error: error.message,
        });

        // Try to get more details about the error
        if (error.response?.data) {
          console.error(
            `   Error details:`,
            JSON.stringify(error.response.data, null, 2)
          );
        }
      }
    }

    // Summary report
    const successful = results.filter((r) => r.success);
    const failed = results.filter((r) => !r.success);

    console.log(`\n📊 Schema Registration Summary:`);
    console.log(`   ✅ Successful: ${successful.length}`);
    console.log(`   ❌ Failed: ${failed.length}`);

    if (successful.length > 0) {
      console.log(
        `   Registered schemas: ${successful
          .map((r) => r.schemaName)
          .join(", ")}`
      );
    }

    if (failed.length > 0) {
      console.log(
        `   Failed schemas: ${failed.map((r) => r.schemaName).join(", ")}`
      );
      console.log(
        `   ⚠️  These schemas will need to be registered manually or the registration retried`
      );
    }

    console.log("✅ Schema registration process completed");
    return results;
  }

  // Validate data against schema
  validateData(data, schemaType) {
    const validator = this.validators[schemaType];
    if (!validator) {
      throw new Error(`No validator found for schema type: ${schemaType}`);
    }

    const isValid = validator(data);
    if (!isValid) {
      const errors = validator.errors;
      throw new Error(
        `Schema validation failed for ${schemaType}: ${JSON.stringify(
          errors,
          null,
          2
        )}`
      );
    }

    return true;
  }

  // Serialize data with schema validation
  async serialize(data, schemaType, subject) {
    try {
      // Validate data against schema
      this.validateData(data, schemaType);

      // Get schema info
      const schemaInfo = await this.getSchema(subject);
      if (!schemaInfo) {
        throw new Error(`Schema not found for subject: ${subject}`);
      }

      // In production, this would use Confluent's serialization format
      // For now, we'll use a simple format with schema ID
      const serializedData = {
        schemaId: schemaInfo.id,
        data: data,
      };

      console.log(`✅ Data validated and serialized for ${schemaType}`);
      return JSON.stringify(serializedData);
    } catch (error) {
      console.error(
        `❌ Serialization failed for ${schemaType}:`,
        error.message
      );
      throw error;
    }
  }

  // Deserialize data with schema validation
  async deserialize(serializedData, schemaType) {
    try {
      const parsed = JSON.parse(serializedData);

      // In production, you would use the schemaId to fetch the schema
      const { schemaId, data } = parsed;

      // Validate deserialized data
      this.validateData(data, schemaType);

      console.log(`✅ Data deserialized and validated for ${schemaType}`);
      return data;
    } catch (error) {
      console.error(
        `❌ Deserialization failed for ${schemaType}:`,
        error.message
      );
      throw error;
    }
  }

  // Get validation errors in a readable format
  getValidationErrors(data, schemaType) {
    const validator = this.validators[schemaType];
    if (!validator) {
      return [`No validator found for schema type: ${schemaType}`];
    }

    const isValid = validator(data);
    if (isValid) {
      return [];
    }

    return validator.errors.map((error) => {
      return `${error.instancePath || "root"} ${error.message}`;
    });
  }
}

// Manual schema registration with retry for specific schema types
async function retrySchemaRegistration(registry, schemaName, maxRetries = 3) {
  const subject = `${schemaName}-Topic-value`;

  for (let attempt = 1; attempt <= maxRetries; attempt++) {
    try {
      console.log(
        `🔄 Attempt ${attempt}/${maxRetries} to register ${schemaName} schema...`
      );

      const result = await registry.registerSchema(subject, schemaName);
      console.log(
        `✅ Successfully registered ${schemaName} schema on attempt ${attempt}`
      );
      return result;
    } catch (error) {
      console.error(
        `❌ Attempt ${attempt} failed for ${schemaName}:`,
        error.message
      );

      if (attempt === maxRetries) {
        console.error(
          `💥 Failed to register ${schemaName} schema after ${maxRetries} attempts`
        );
        throw error;
      }

      // Wait before retrying
      const delay = attempt * 1000; // Exponential backoff
      console.log(`⏳ Waiting ${delay}ms before retry...`);
      await new Promise((resolve) => setTimeout(resolve, delay));
    }
  }
}

// Check and fix missing schemas
async function ensureSchemaExists(registry, schemaName) {
  const subject = `${schemaName}-Topic-value`;

  try {
    await registry.getSchema(subject);
    console.log(`✅ Schema ${subject} exists and is accessible`);
    return true;
  } catch (error) {
    console.warn(`⚠️  Schema ${subject} not found, attempting to register...`);

    try {
      await retrySchemaRegistration(registry, schemaName);
      return true;
    } catch (registrationError) {
      console.error(
        `❌ Failed to register ${schemaName} schema:`,
        registrationError.message
      );
      return false;
    }
  }
}

// Export the SchemaRegistry class and predefined schemas
module.exports = {
  SchemaRegistry,
  jsonSchemas,
  avroSchemas,
};
