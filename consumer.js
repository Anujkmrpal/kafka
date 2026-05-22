/**
 * consumer.js - Kafka Message Consumer
 * 
 * This script demonstrates how to receive (subscribe) and process messages from a Kafka topic.
 * A consumer is an application that reads records from Kafka.
 * 
 * Key Concept: Consumer Groups
 * - Multiple consumers can work together in a group
 * - Each partition is read by only ONE consumer in a group (parallel processing)
 * - Multiple groups can read the same topic independently (broadcast)
 */

/**
 * Kafka Client Configuration
 * - clientId: Unique identifier for this consumer
 * - brokers: List of Kafka broker addresses (bootstrap servers)
 */
const { kafka } = require('./client'); // Import shared Kafka configuration from client.js

/**
 * Create a Consumer Instance
 * 
 * Parameters:
 * - groupId: 'test-group' - Consumer group identifier
 *   All consumers with the same groupId form a consumer group.
 *   Partitions are distributed among group members for parallel processing.
 */
const consumer = kafka.consumer({ groupId: 'test-group' });

/**
 * Main function: Subscribe to a topic and consume messages
 */
async function run() {
  try {
    // Step 1: Connect the consumer to the Kafka cluster
  await consumer.connect();
  console.log('✓ Consumer connected to Kafka');
  
  // Step 2: Subscribe to the topic
  // fromBeginning: true = Read ALL messages from the beginning (including old ones)
  //              false = Read only NEW messages from this point forward
  await consumer.subscribe({ 
    topic: 'test-topic', 
    fromBeginning: true  // Start reading from the earliest message
  });
  console.log('✓ Subscribed to test-topic');
  console.log('\n📨 Waiting for messages (Press Ctrl+C to exit)...\n');

  // Step 3: Start consuming messages
  // The consumer runs indefinitely, waiting for new messages
  // This is an event-driven approach - the callback executes for each message
  await consumer.run({
    // eachMessage: Callback function executed for EACH message received
    eachMessage: async ({ topic, partition, message }) => {
      // Parameters:
      // - topic: The topic the message came from
      // - partition: Which partition this message was in (for parallel processing)
      // - message: The actual message object
      
      try {
        console.log({
          topic,
          partition,
          value: message.value.toString(),  // Convert Buffer to string for display
          key: message.key?.toString(),     // (Optional) Message key if present
          offset: message.offset,           // Position of this message in the partition
          timestamp: message.timestamp,     // When the message was produced
        });
      } catch (err) {
        console.error('❌ Error processing message:', err.message);
      }
    }
  });
  } catch (error) {
    console.error('❌ Consumer Error:', error.message);
    process.exit(1);
  }
}

// Handle graceful shutdown (Ctrl+C)
process.on('SIGINT', async () => {
  console.log('\n\n🛑 Shutting down consumer...');
  await consumer.disconnect();
  console.log('✓ Consumer disconnected');
  process.exit(0);
});

process.on('SIGTERM', async () => {
  console.log('\n\n🛑 Shutting down consumer...');
  await consumer.disconnect();
  console.log('✓ Consumer disconnected');
  process.exit(0);
});

// Execute the consumer (runs indefinitely listening for messages)
run().catch(err => {
  console.error('❌ Consumer startup error:', err);
  process.exit(1);
});