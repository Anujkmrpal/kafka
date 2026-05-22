/**
 * client.js - Kafka Configuration & Connection Setup
 * 
 * This file serves as the central Kafka configuration module.
 * It creates a Kafka client instance that is reused across producer, consumer, and admin modules.
 * This is a best practice to avoid creating multiple Kafka instances.
 */

const { Kafka } = require('kafkajs');

/**
 * Initialize Kafka Client
 * 
 * Parameters:
 * - clientId: 'app' - Unique identifier for this client (used for logging and server-side tracking)
 * - brokers: ['localhost:9092'] - Array of Kafka broker addresses
 *   Format: [hostname:port, ...]
 *   This tells the client where to find the Kafka cluster
 * 
 * The broker address is the bootstrap server that the client connects to initially.
 * Once connected, the broker provides metadata about the Kafka cluster topology.
 */
exports.kafka = new Kafka({
  clientId: 'app',
  brokers: ['localhost:9092']
});