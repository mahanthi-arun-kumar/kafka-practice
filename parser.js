const fs = require("fs");
const XLSX = require("xlsx");

// Function to read field mappings from a single Excel file with multiple sheets
function readFieldMappingsFromSingleExcelFile(excelFilePath) {
  try {
    const workbook = XLSX.readFile(excelFilePath);
    const fieldMappings = {};

    // Map sheet names to record types
    const sheetMapping = {
      Subscriber: "SUB",
      Patient: "PAT",
      Case: "CAS",
      Service: "SVC",
    };

    Object.entries(sheetMapping).forEach(([sheetName, recordType]) => {
      if (workbook.SheetNames.includes(sheetName)) {
        console.log(`Reading ${recordType} mappings from sheet: ${sheetName}`);

        const worksheet = workbook.Sheets[sheetName];
        const data = XLSX.utils.sheet_to_json(worksheet);

        const fields = [];

        data.forEach((row) => {
          const fieldName =
            row["Field Name"] ||
            row.FIELD_NAME ||
            row.FieldName ||
            row.field_name;
          const outputFieldName =
            row["Output Field Name"] ||
            row.OUTPUT_FIELD_NAME ||
            row.OutputFieldName;
          const startPos =
            row["Start Postion"] ||
            row["Start Position"] ||
            row.START_POSITION ||
            row.StartPosition ||
            row.start_position ||
            row.START;
          const endPos =
            row["End Position"] ||
            row.END_POSITION ||
            row.EndPosition ||
            row.end_position ||
            row.END;

          // Skip the record type field and fields marked as N/A
          if (
            outputFieldName === "N/A" ||
            !outputFieldName ||
            !fieldName ||
            !startPos ||
            !endPos
          ) {
            return;
          }

          fields.push({
            name: outputFieldName,
            start: parseInt(startPos),
            end: parseInt(endPos),
          });
        });

        // Sort fields by start position
        fields.sort((a, b) => a.start - b.start);
        fieldMappings[recordType] = fields;

        console.log(
          `Successfully loaded ${fields.length} fields for ${recordType}`
        );
      } else {
        console.warn(`Sheet '${sheetName}' not found in Excel file`);
      }
    });

    return fieldMappings;
  } catch (error) {
    console.error(`Error reading Excel file:`, error);
    throw new Error(
      `Failed to read field mappings from Excel file: ${error.message}`
    );
  }
}

// Function to read field mappings from a single Excel file
function readFieldMappingsFromSingleExcel(excelFilePath, recordType) {
  try {
    const workbook = XLSX.readFile(excelFilePath);
    const sheetName = workbook.SheetNames[0];
    const worksheet = workbook.Sheets[sheetName];
    const data = XLSX.utils.sheet_to_json(worksheet);

    const fields = [];

    data.forEach((row) => {
      const fieldName =
        row["Field Name"] || row.FIELD_NAME || row.FieldName || row.field_name;
      const outputFieldName =
        row["Output Field Name"] ||
        row.OUTPUT_FIELD_NAME ||
        row.OutputFieldName;
      const startPos =
        row["Start Postion"] ||
        row["Start Position"] ||
        row.START_POSITION ||
        row.StartPosition ||
        row.start_position ||
        row.START;
      const endPos =
        row["End Position"] ||
        row.END_POSITION ||
        row.EndPosition ||
        row.end_position ||
        row.END;

      // Skip the record type field and fields marked as N/A
      if (
        outputFieldName === "N/A" ||
        !outputFieldName ||
        !fieldName ||
        !startPos ||
        !endPos
      ) {
        return;
      }

      fields.push({
        name: outputFieldName,
        start: parseInt(startPos),
        end: parseInt(endPos),
      });
    });

    // Sort fields by start position
    fields.sort((a, b) => a.start - b.start);

    return fields;
  } catch (error) {
    console.error(`Error reading Excel file for ${recordType}:`, error);
    throw new Error(
      `Failed to read field mappings from Excel file for ${recordType}: ${error.message}`
    );
  }
}

// Function to read field mappings from multiple Excel files
function readFieldMappingsFromMultipleExcels(excelFiles) {
  const fieldMappings = {};

  Object.entries(excelFiles).forEach(([recordType, filePath]) => {
    if (filePath && fs.existsSync(filePath)) {
      try {
        console.log(`Reading ${recordType} mappings from: ${filePath}`);
        fieldMappings[recordType] = readFieldMappingsFromSingleExcel(
          filePath,
          recordType
        );
        console.log(
          `Successfully loaded ${fieldMappings[recordType].length} fields for ${recordType}`
        );
      } catch (error) {
        console.warn(
          `Failed to read ${recordType} Excel file, will use default if available:`,
          error.message
        );
      }
    } else {
      console.warn(`Excel file not found for ${recordType}: ${filePath}`);
    }
  });

  return fieldMappings;
}

// // Fallback hardcoded field mappings (keeping original as backup)
// const defaultFieldMappings = {
//   SUB: [
//     { name: "CASE_NUMBER", start: 4, end: 19 },
//     { name: "MEM_ID", start: 20, end: 35 },
//     { name: "MEM_FIRST_NAME", start: 36, end: 51 },
//     { name: "MEM_MIDDLE_NAME", start: 52, end: 67 },
//     { name: "MEM_LAST_NAME", start: 68, end: 83 },
//     { name: "MEM_ADD_1", start: 84, end: 99 },
//     { name: "MEM_ADD_2", start: 100, end: 115 },
//     { name: "MEM_CITY", start: 116, end: 131 },
//     { name: "MEM_PIN", start: 132, end: 147 },
//   ],
//   PAT: [
//     { name: "CASE_NUMBER", start: 4, end: 19 },
//     { name: "PAT_ID", start: 20, end: 35 },
//     { name: "PAT_FIRST_NAME", start: 36, end: 51 },
//     { name: "PAT_MIDDLE_NAME", start: 52, end: 67 },
//     { name: "PAT_LAST_NAME", start: 68, end: 83 },
//     { name: "PAT_SEX", start: 84, end: 99 },
//     { name: "PAT_DOB", start: 100, end: 115 },
//     { name: "PAT_PLANE_TYPE", start: 116, end: 131 },
//     { name: "PAT_PLAN_NAME", start: 132, end: 147 },
//   ],
//   CAS: [
//     { name: "CASE_NUMBER", start: 4, end: 19 },
//     { name: "CASE_TYPE", start: 20, end: 35 },
//     { name: "CASE_CODE", start: 36, end: 51 },
//     { name: "CASE_START_DATE", start: 52, end: 67 },
//     { name: "CASE_END_DATE", start: 68, end: 83 },
//     { name: "CASE_AUTH_TYPE", start: 84, end: 99 },
//     { name: "CASE_STATUS", start: 100, end: 115 },
//   ],
//   SVC: [
//     { name: "CASE_NUMBER", start: 4, end: 19 },
//     { name: "SVC_ID", start: 20, end: 35 },
//     { name: "SVC_TYPE", start: 36, end: 51 },
//     { name: "SVC_CODE", start: 52, end: 67 },
//     { name: "SVC_FAC_ID", start: 68, end: 83 },
//     { name: "SVC_FAC_NAME", start: 84, end: 99 },
//     { name: "SVC_PHY_ID", start: 100, end: 115 },
//     { name: "SVC_PHY_NAME", start: 116, end: 131 },
//   ],
// };

function parseRecord(line, recordType, fieldMappings) {
  const mapping = fieldMappings[recordType];
  if (!mapping) {
    throw new Error(`Unknown record type: ${recordType}`);
  }

  const record = {};
  mapping.forEach((field) => {
    const value = line.substring(field.start - 1, field.end).trim();
    record[field.name] = value;
  });

  return record;
}

function parseTextFile(filePath, fieldMappings) {
  const data = fs.readFileSync(filePath, "utf8");
  const lines = data.split("\n").filter((line) => line.trim() !== "");

  const records = [];
  let currentRecord = null;

  lines.forEach((line) => {
    const recordType = line.substring(0, 3);

    // Skip header and trailer records
    if (recordType === "HDR" || recordType === "TRL") {
      return;
    }

    if (recordType === "SUB") {
      // Start new record
      if (currentRecord) {
        records.push(currentRecord);
      }

      currentRecord = {
        Subscriber: parseRecord(line, "SUB", fieldMappings),
        Patient: {},
        Case: {},
        Service: {},
      };
    } else if (currentRecord) {
      // Add related records to current record
      switch (recordType) {
        case "PAT":
          currentRecord.Patient = parseRecord(line, "PAT", fieldMappings);
          break;
        case "CAS":
          currentRecord.Case = parseRecord(line, "CAS", fieldMappings);
          break;
        case "SVC":
          currentRecord.Service = parseRecord(line, "SVC", fieldMappings);
          break;
      }
    }
  });

  // Add the last record
  if (currentRecord) {
    records.push(currentRecord);
  }

  return records;
}

module.exports = {
  parseTextFile,
  readFieldMappingsFromMultipleExcels,
  readFieldMappingsFromSingleExcelFile,
};
