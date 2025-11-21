import { Kafka } from "kafkajs";
import avro from "avsc";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

// Get current directory for ES modules
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Load Avro schema
const schemaPath = path.join(__dirname, "../schemas/order.avsc");
const orderSchema = avro.Type.forSchema(
  JSON.parse(fs.readFileSync(schemaPath, "utf-8"))
);

// Kafka configuration
const kafka = new Kafka({
  clientId: "order-consumer",
  brokers: ["localhost:9092"],
});

const consumer = kafka.consumer({ groupId: "order-processing-group" });
const retryConsumer = kafka.consumer({ groupId: "order-retry-group" });
const dlqProducer = kafka.producer(); // Producer for DLQ
const retryProducer = kafka.producer(); // Producer for Retry topic

// Configuration
const MAX_RETRIES = 3;
const RETRY_DELAY = 1000; // 1 second base delay

// State for running average and tracking
let totalPrice = 0;
let orderCount = 0;
let runningAverage = 0;
let failedOrderCount = 0;
let retryCount = 0;
let dlqCount = 0;
let retryTopicCount = 0;

// Deserialize order using Avro
function deserializeOrder(buffer) {
  return orderSchema.fromBuffer(buffer);
}

// Simulate different types of failures for demonstration
async function processOrder(order, attempt = 1) {
  // Simulate different failure scenarios:
  // 1. Orders with price > 800: Temporary failures (will succeed on retry)
  // 2. Product "Charger": Permanent failure (goes to DLQ)
  // 3. Product "USB Cable": Permanent failure (goes to DLQ)
  // 4. 20% random temporary failures

  const isExpensiveOrder = order.price > 800;
  const isPermanentFailureProduct =
    order.product === "Charger" || order.product === "USB Cable";
  const randomFailure = Math.random() < 0.2;

  // Permanent failures (will always fail and go to DLQ after retries)
  if (isPermanentFailureProduct) {
    throw new Error(
      `Permanent failure: Product "${order.product}" unavailable in inventory`
    );
  }

  // Temporary failures (should succeed on retry)
  if ((isExpensiveOrder || randomFailure) && attempt <= 2) {
    throw new Error(
      `Temporary failure: ${
        isExpensiveOrder
          ? "High-value order requires validation"
          : "Network timeout"
      }`
    );
  }

  // Successfully process the order
  totalPrice += order.price;
  orderCount++;
  runningAverage = totalPrice / orderCount;

  console.log(
    `✅ Processed Order: ${order.orderId} | Product: ${
      order.product
    } | Price: $${order.price.toFixed(2)}`
  );
  console.log(
    `📊 Running Average: $${runningAverage.toFixed(
      2
    )} | Processed: ${orderCount} | Failed: ${dlqCount} | Retries: ${retryCount}`
  );
  console.log("─────────────────────────────────────────────────────────");
}

// Send failed message to Retry topic
async function sendToRetryTopic(message, error, attempt) {
  try {
    const order = deserializeOrder(message.value);
    await retryProducer.send({
      topic: "orders-retry",
      messages: [
        {
          key: message.key,
          value: message.value,
          headers: {
            "original-topic": message.headers?.["original-topic"] || "orders",
            "error-message": error.message,
            "retry-attempt": attempt.toString(),
            "sent-to-retry-at": new Date().toISOString(),
            "order-id": order.orderId,
            product: order.product,
            price: order.price.toString(),
          },
        },
      ],
    });
    retryTopicCount++;
    console.log(
      `🔄 RETRY TOPIC: Order ${order.orderId} (${
        order.product
      }) | Attempt: ${attempt} | Will retry in ${
        RETRY_DELAY * Math.pow(2, attempt - 1)
      }ms`
    );
  } catch (retryError) {
    console.error("❌ Failed to send to retry topic:", retryError);
  }
}

// Send failed message to DLQ
async function sendToDLQ(message, error, retries) {
  try {
    const order = deserializeOrder(message.value);
    await dlqProducer.send({
      topic: "orders-dlq",
      messages: [
        {
          key: message.key,
          value: message.value,
          headers: {
            "original-topic": "orders",
            "error-message": error.message,
            "failed-at": new Date().toISOString(),
            "retry-count": retries.toString(),
            "order-id": order.orderId,
            product: order.product,
            price: order.price.toString(),
          },
        },
      ],
    });
    dlqCount++;
    console.log(
      `💀 DLQ: Order ${order.orderId} (${
        order.product
      } - $${order.price.toFixed(2)}) | Reason: ${error.message}`
    );
    console.log(`📛 Total DLQ Messages: ${dlqCount}`);
  } catch (dlqError) {
    console.error("❌ Failed to send to DLQ:", dlqError);
  }
}

// Process message from main topic
async function processMessage(message, isRetry = false) {
  const order = deserializeOrder(message.value);
  const currentAttempt = isRetry
    ? parseInt(message.headers?.["retry-attempt"] || "0") + 1
    : 1;

  try {
    await processOrder(order, currentAttempt);

    // If this was a retry that succeeded
    if (isRetry) {
      console.log(
        `🔄 ✅ Retry succeeded on attempt ${currentAttempt} for Order ${order.orderId}`
      );
    }
  } catch (error) {
    retryCount++;

    if (currentAttempt < MAX_RETRIES) {
      // Send to retry topic
      console.warn(
        `⚠️  Attempt ${currentAttempt}/${MAX_RETRIES} failed for Order ${order.orderId} (${order.product})`
      );
      console.warn(`   Error: ${error.message}`);
      await sendToRetryTopic(message, error, currentAttempt);
    } else {
      // Max retries exceeded, send to DLQ
      console.error(
        `❌ FAILED: Order ${order.orderId} after ${MAX_RETRIES} attempts`
      );
      await sendToDLQ(message, error, currentAttempt);
    }
  }
}

// Main consumer function
async function runConsumer() {
  // Connect all consumers and producers
  await consumer.connect();
  await retryConsumer.connect();
  await dlqProducer.connect();
  await retryProducer.connect();

  console.log("✓ Consumer connected to Kafka");
  console.log("✓ Retry Consumer connected");
  console.log("✓ DLQ Producer connected");
  console.log("✓ Retry Producer connected");
  console.log("─────────────────────────────────────────────────────────");

  // Subscribe to the orders topic
  await consumer.subscribe({ topic: "orders", fromBeginning: true });

  // Subscribe to the retry topic
  await retryConsumer.subscribe({ topic: "orders-retry", fromBeginning: true });

  // Process messages from main orders topic
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        await processMessage(message, false);
      } catch (error) {
        console.error("❌ Unexpected error:", error);
      }
    },
  });

  // Process messages from retry topic with delay
  await retryConsumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const attempt = parseInt(message.headers?.["retry-attempt"] || "1");
        const backoffDelay = RETRY_DELAY * Math.pow(2, attempt - 1);

        console.log(
          `⏰ Processing retry message for Order ${message.key.toString()} after ${backoffDelay}ms delay`
        );
        await new Promise((resolve) => setTimeout(resolve, backoffDelay));

        await processMessage(message, true);
      } catch (error) {
        console.error("❌ Unexpected error in retry consumer:", error);
      }
    },
  });
}

// Handle graceful shutdown
async function shutdown() {
  console.log("\n🛑 Shutting down consumer...");
  console.log("\n" + "═".repeat(60));
  console.log("📊 FINAL STATISTICS");
  console.log("═".repeat(60));
  console.log(`✅ Successfully Processed Orders: ${orderCount}`);
  console.log(`🔄 Retry Topic Messages: ${retryTopicCount}`);
  console.log(`💀 Dead Letter Queue (DLQ): ${dlqCount} messages`);
  console.log(`🔄 Total Retry Attempts: ${retryCount}`);
  console.log(`📈 Running Average Price: $${runningAverage.toFixed(2)}`);
  console.log(`💰 Total Revenue: $${totalPrice.toFixed(2)}`);
  console.log(
    `📉 Success Rate: ${
      orderCount > 0
        ? ((orderCount / (orderCount + dlqCount)) * 100).toFixed(2)
        : 0
    }%`
  );
  console.log("═".repeat(60));

  await consumer.disconnect();
  await retryConsumer.disconnect();
  await dlqProducer.disconnect();
  await retryProducer.disconnect();
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

// Start the consumer
runConsumer().catch(console.error);
