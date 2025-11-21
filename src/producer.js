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
  clientId: "order-producer",
  brokers: ["localhost:9092"],
});

const producer = kafka.producer();

// Sample products
const products = [
  "Laptop",
  "Mouse",
  "Keyboard",
  "Monitor",
  "Headphones",
  "Webcam",
  "USB Cable",
  "Charger",
  "SSD Drive",
  "RAM",
];

// Generate random order
function generateOrder(orderId) {
  return {
    orderId: orderId.toString(),
    product: products[Math.floor(Math.random() * products.length)],
    price: parseFloat((Math.random() * 1000 + 10).toFixed(2)),
  };
}

// Serialize order using Avro
function serializeOrder(order) {
  return orderSchema.toBuffer(order);
}

// Main producer function
async function runProducer() {
  await producer.connect();
  console.log("✓ Producer connected to Kafka");

  let orderId = 1000;

  // Send orders continuously
  setInterval(async () => {
    try {
      const order = generateOrder(orderId++);
      const serializedOrder = serializeOrder(order);

      await producer.send({
        topic: "orders",
        messages: [
          {
            key: order.orderId,
            value: serializedOrder,
          },
        ],
      });

      console.log(`📤 Sent Order: ${JSON.stringify(order)}`);
    } catch (error) {
      console.error("❌ Error producing message:", error);
    }
  }, 2000); // Send a message every 2 seconds
}

// Handle graceful shutdown
process.on("SIGINT", async () => {
  console.log("\n🛑 Shutting down producer...");
  await producer.disconnect();
  process.exit(0);
});

process.on("SIGTERM", async () => {
  console.log("\n🛑 Shutting down producer...");
  await producer.disconnect();
  process.exit(0);
});

// Start the producer
runProducer().catch(console.error);
