/**
 * producer.js - Kafka Message Producer (Interactive Version)
 * 
 * This script demonstrates how to send (publish) messages to a Kafka topic.
 * It accepts user input and sends messages with intelligent partitioning.
 */

const readline = require('readline'); // Correct import
const { kafka } = require('./client'); // Import shared Kafka configuration

/**
 * Create a Producer Instance
 * The producer is responsible for sending messages to topics
 */
const producer = kafka.producer();

/**
 * Create readline interface for user input
 */
const rl = readline.createInterface({
  input: process.stdin,
  output: process.stdout
});

/**
 * Main function: Initialize producer and handle user input
 * 
 * Format: "name location"
 * Example: "Alice north" or "Bob south"
 */
async function run() {
  try {
    // Step 1: Connect the producer to the Kafka cluster
    await producer.connect();
    console.log('✓ Producer connected to Kafka');
    console.log('\n📝 Enter messages in format: "name location"');
    console.log('   Example: "Alice north" or "Bob south"');
    console.log('   Type "exit" to quit\n');

    rl.setPrompt('> ');
    rl.prompt();

    // Step 2: Handle each line of input from user
    rl.on('line', async (input) => {
      if (input.toLowerCase() === 'exit') {
        console.log('\n🛑 Closing producer...');
        rl.close();
        return;
      }

      try {
        const [name, location] = input.trim().split(' ');

        // Validate input
        if (!name || !location) {
          console.log('❌ Invalid format. Use: "name location" (e.g., "Alice north")');
          rl.prompt();
          return;
        }

        // Step 3: Send a message to the 'test-topic'
        // The partition is determined by the KEY (not manually set)
        // Messages with same key always go to same partition (ordered)
        const result = await producer.send({
          topic: 'test-topic',
          messages: [
            {
              key: location, // Key determines partition (south/north)
              value: `Hello ${name} from ${location}`, // Message payload
              partition: location === 'south' ? 0 : 1 // Optional manual partitioning (for demonstration)
              // Kafka automatically assigns partition based on key:
              // Same key = same partition (guarantees ordering)
            },
          ],
        });

        console.log('✓ Message Sent Successfully!');
        console.log(`  Partition: ${result[0].partition} | Offset: ${result[0].offset}`);
        console.log(`  Key: ${location} | Value: Hello ${name} from ${location}\n`);

      } catch (error) {
        console.error('❌ Error sending message:', error.message);
      }

      rl.prompt(); // Prompt for next message
    });

    // Step 4: Handle readline close event
    rl.on('close', async () => {
      try {
        await producer.disconnect();
        console.log('✓ Producer disconnected');
        process.exit(0);
      } catch (error) {
        console.error('❌ Error disconnecting:', error.message);
        process.exit(1);
      }
    });

  } catch (error) {
    console.error('❌ Producer Error:', error.message);
    process.exit(1);
  }
}

// Execute the producer
run();