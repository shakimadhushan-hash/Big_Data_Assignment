# Kafka Order Processing System

A real-time order processing system built with Node.js, Apache Kafka, and Avro serialization. This system demonstrates real-time data aggregation, retry logic for handling failures, and a Dead Letter Queue (DLQ) for permanently failed messages.

## 🎯 Features

- **Avro Serialization**: Efficient binary serialization for order messages
- **Real-time Aggregation**: Running average calculation of order prices
- **Retry Logic**: Automatic retry mechanism with exponential backoff for temporary failures
- **Dead Letter Queue (DLQ)**: Separate topic for permanently failed messages
- **Kafka Integration**: Producer-consumer pattern using KafkaJS
- **Docker Support**: Easy setup with Docker Compose

## 📋 Prerequisites

- Node.js (v16 or higher)
- Docker and Docker Compose
- Git

## 🚀 Installation & Setup

### 1. Clone the Repository

```bash
git clone <your-repository-url>
cd Shakila
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Start Kafka Infrastructure

Start Kafka, Zookeeper, and Kafka UI using Docker Compose:

```bash
docker-compose up -d
```

Verify that all services are running:

```bash
docker-compose ps
```

You should see:

- **zookeeper** on port 2181
- **kafka** on port 9092
- **kafka-ui** on port 8080 (accessible at http://localhost:8080)

### 4. Environment Configuration

Copy the example environment file:

```bash
cp .env.example .env
```

The default configuration should work out of the box.

## 🎮 Running the System

### Option 1: Run Producer and Consumer Separately

**Terminal 1 - Start the Producer:**

```bash
npm run producer
```

**Terminal 2 - Start the Consumer:**

```bash
npm run consumer
```

### Option 2: Run Both Together (Background)

```bash
npm start
```

## 📊 Monitoring

### Kafka UI Dashboard

Open your browser and navigate to:

```
http://localhost:8080
```

Here you can:

- View topics (`orders` and `orders-dlq`)
- Monitor message throughput
- Inspect message contents
- Check consumer groups

### Console Output

**Producer Output:**

```
✓ Producer connected to Kafka
📤 Sent Order: {"orderId":"1000","product":"Laptop","price":545.32}
📤 Sent Order: {"orderId":"1001","product":"Mouse","price":45.67}
```

**Consumer Output:**

```
✓ Consumer connected to Kafka
✓ DLQ Producer connected
─────────────────────────────────────────────────────────
✅ Processed Order: 1000 | Product: Laptop | Price: $545.32
📊 Running Average: $545.32 (Total Orders: 1)
─────────────────────────────────────────────────────────
⚠️  Retry 1/3 for Order 1001: Temporary processing failure
✅ Processed Order: 1001 | Product: Mouse | Price: $45.67
📊 Running Average: $295.50 (Total Orders: 2)
─────────────────────────────────────────────────────────
```

## 🏗️ Project Structure

```
Shakila/
├── src/
│   ├── producer.js          # Kafka producer with Avro serialization
│   └── consumer.js          # Kafka consumer with retry logic and DLQ
├── schemas/
│   └── order.avsc           # Avro schema definition for orders
├── docker-compose.yml       # Docker configuration for Kafka
├── package.json             # Node.js dependencies
├── .env.example             # Environment variables template
├── .gitignore              # Git ignore rules
└── README.md               # This file
```

## 🔧 How It Works

### Order Schema (order.avsc)

```json
{
  "type": "record",
  "name": "Order",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "product", "type": "string" },
    { "name": "price", "type": "float" }
  ]
}
```

### Producer Flow

1. Generates random order data every 2 seconds
2. Serializes the order using Avro schema
3. Sends to Kafka `orders` topic
4. Logs sent orders to console

### Consumer Flow

1. Subscribes to `orders` topic
2. Deserializes Avro messages
3. Attempts to process each order
4. **Retry Logic**: If processing fails, retries up to 3 times with exponential backoff
5. **DLQ**: After max retries, sends failed messages to `orders-dlq` topic
6. **Aggregation**: Calculates and displays running average of prices

### Retry Mechanism

- **Max Retries**: 3 attempts
- **Retry Delay**: 2 seconds (with exponential backoff)
- **Simulated Failures**: 20% random failure rate for demonstration

### Dead Letter Queue

Failed messages are sent to `orders-dlq` topic with metadata:

- Original topic name
- Error message
- Timestamp of failure

## 🧪 Testing

### Test Retry Logic

The consumer simulates random failures (20% chance). You'll see retry attempts in the console:

```
⚠️  Retry 1/3 for Order 1005: Temporary processing failure
⚠️  Retry 2/3 for Order 1005: Temporary processing failure
✅ Processed Order: 1005 | Product: Keyboard | Price: $125.45
```

### Test Dead Letter Queue

If an order fails after max retries, it's sent to DLQ:

```
❌ Max retries exceeded for Order 1010
💀 Sent to DLQ: Order 1010
```

You can view DLQ messages in Kafka UI at http://localhost:8080

## 🛑 Stopping the System

### Stop Producer/Consumer

Press `Ctrl+C` in the terminal running the producer or consumer.

### Stop Kafka Infrastructure

```bash
docker-compose down
```

To remove volumes as well:

```bash
docker-compose down -v
```

## 📝 Assignment Requirements Checklist

- ✅ Kafka-based system with producer and consumer
- ✅ Avro serialization for messages
- ✅ Real-time aggregation (running average of prices)
- ✅ Retry logic for temporary failures (3 retries with exponential backoff)
- ✅ Dead Letter Queue for permanently failed messages
- ✅ Node.js/JavaScript implementation
- ✅ Git repository with proper documentation
- ✅ Can be demonstrated live

## 🐛 Troubleshooting

### Kafka Connection Errors

If you see connection errors, ensure:

1. Docker containers are running: `docker-compose ps`
2. Kafka is accessible: `docker logs kafka`
3. Wait 30 seconds after starting Docker Compose for Kafka to be ready

### Port Already in Use

If port 9092 or 8080 is already in use:

1. Check what's using the port: `netstat -ano | findstr :9092`
2. Either stop that service or modify the port in `docker-compose.yml`

### Node Modules Issues

```bash
rm -rf node_modules package-lock.json
npm install
```

## 👨‍💻 Author

Student Name: Shakila  
Course: Big Data - Semester 8  
University: University of Ruhuna

## 📄 License

This project is for academic purposes.

---

**Happy Coding! 🚀**
