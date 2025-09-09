import { config } from "dotenv";
config();

import { Kafka } from "kafkajs";
import { createObjectCsvWriter } from "csv-writer";

// --- Configuration ---
const brokers = process.env.KAFKA_BROKERS.split(",");
const saslUsername = process.env.KAFKA_SASL_USERNAME;
const saslPassword = process.env.KAFKA_SASL_PASSWORD;
const topic = process.env.KAFKA_METER_READINGS_TOPIC;
const outputFile = "messages.csv";
const startTime = new Date("2025-09-03T00:00:00Z").getTime();
const endTime = new Date("2025-09-03T06:00:00Z").getTime();

// --- Kafka and CSV Writer Setup ---
const csvWriter = createObjectCsvWriter({
  path: outputFile,
  header: [
    { id: "partition", title: "Partition" },
    { id: "offset", title: "Offset" },
    { id: "timestamp", title: "Timestamp" },
    { id: "key", title: "Key" },
    { id: "value", title: "Value" },
  ],
  append: false,
});

const kafka = new Kafka({
  clientId: "message-exporter",
  brokers,
  ssl: true,
  sasl: {
    mechanism: "plain",
    username: saslUsername,
    password: saslPassword,
  },
  // Increase request timeout for admin operations on potentially large topics
  requestTimeout: 60000,
});

const consumer = kafka.consumer({
  groupId: `exporter-${Date.now()}`,
  // Increase session timeout to avoid rebalances during processing
  sessionTimeout: 60000,
});
const admin = kafka.admin();

const run = async () => {
  console.log("Connecting to Kafka...");
  await admin.connect();
  await consumer.connect();
  console.log("Successfully connected.");

  console.log(`Fetching partition information for topic "${topic}"...`);

  // 1. Get starting offsets from timestamp
  const startOffsetsByTimestamp = await admin.fetchTopicOffsetsByTimestamp(topic, startTime);

  // 2. Get latest offsets (high watermarks)
  const latestOffsets = await admin.fetchTopicOffsets(topic);

  // 3. Prepare state for each partition
  const partitionStates = new Map();
  for (const p of latestOffsets) {
    const startOffsetInfo = startOffsetsByTimestamp.find(s => s.partition === p.partition);
    const startOffset = startOffsetInfo?.offset;

    // We only care about partitions that have messages after the start time
    if (startOffset && startOffset !== "-1") {
      partitionStates.set(p.partition, {
        startOffset: BigInt(startOffset),
        highWatermark: BigInt(p.offset),
        isFinished: false,
      });
    }
  }

  const partitionsToConsume = Array.from(partitionStates.keys());
  if (partitionsToConsume.length === 0) {
    console.log("No partitions have messages in the specified time range. Exiting.");
    return;
  }

  console.log(`Will consume from ${partitionsToConsume.length} partitions between ${new Date(startTime).toISOString()} and ${new Date(endTime).toISOString()}`);

  await consumer.subscribe({ topic, fromBeginning: false });

  // This promise resolves when all partitions are finished
  const consumptionPromise = new Promise(async (resolve) => {
    // 4. Seek to start offsets on assignment
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
      console.log("Partitions assigned. Seeking to start offsets...");
      const assignedPartitions = payload.memberAssignment[topic];
      if (!assignedPartitions) {
          console.log("Warning: Consumer joined group but was not assigned any partitions for the topic.");
          return;
      }
      for (const partition of assignedPartitions) {
        if (partitionStates.has(partition)) {
          const offset = partitionStates.get(partition).startOffset.toString();
          consumer.seek({ topic, partition, offset });
          console.log(`  - Partition ${partition} seeked to offset ${offset}`);
        }
      }
    });

    let finishedCount = 0;
    const checkCompletion = () => {
      finishedCount++;
      if (finishedCount === partitionsToConsume.length) {
        console.log("All partitions finished.");
        resolve();
      }
    };

    // 5. Run consumer and process messages
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        const state = partitionStates.get(partition);
        if (!state || state.isFinished) return;

        const messageTimestamp = parseInt(message.timestamp, 10);
        const messageOffset = BigInt(message.offset);

        let shouldStop = false;

        // Stop condition 1: Message is past the end time
        if (messageTimestamp > endTime) {
          console.log(`Partition ${partition}: Finished (message timestamp ${new Date(messageTimestamp).toISOString()} is after end time).`);
          shouldStop = true;
        }

        // Stop condition 2: Reached the high watermark that we captured at the start
        if (messageOffset >= state.highWatermark - 1n) {
          console.log(`Partition ${partition}: Finished (reached initial high watermark ${state.highWatermark}).`);
          shouldStop = true;
        }

        if (shouldStop) {
          state.isFinished = true;
          consumer.pause([{ topic, partition }]);
          checkCompletion();
          return;
        }

        // If message is within the time window, write it
        if (messageTimestamp >= startTime) {
          await csvWriter.writeRecords([
            {
              partition,
              offset: message.offset,
              timestamp: new Date(messageTimestamp).toISOString(),
              key: message.key?.toString() || "",
              value: message.value?.toString() || "",
            },
          ]);
        }
      },
    });
  });

  await consumptionPromise;

  console.log(`✅ Export complete. Messages saved to ${outputFile}.`);
};

run()
  .catch(e => {
    console.error("An unexpected error occurred:", e);
    process.exit(1);
  })
  .finally(async () => {
    console.log("Disconnecting Kafka clients...");
    try {
      await consumer.disconnect();
      await admin.disconnect();
    } catch (disconnectError) {
      console.error("Failed to disconnect Kafka clients:", disconnectError);
    }
  });