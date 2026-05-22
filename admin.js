/**
 * admin.js - Kafka Cluster Administration
 * 
 * This script handles administrative operations like:
 * - Creating topics
 * - Managing partitions
 * - Listing existing topics
 * - Configuring brokers
 */

const { kafka } = require('./client'); // Import shared Kafka configuration

/**
 * Create Admin Client
 * The admin client is used for cluster management operations
 */
const admin = kafka.admin();

/**
 * Main function: Admin operations
 * 
 * Steps:
 * 1. Connect admin client to Kafka cluster
 * 2. Create a topic 'test-topic' with 2 partitions (with error handling)
 *    - More partitions = higher parallelism for consumers
 * 3. List all topics in the cluster to verify creation
 */
async function run() {
    try {
        // Step 1: Connect to the Kafka cluster
        await admin.connect();
        console.log('✓ Admin Connected');
        
        // Step 2: Create the topic with configuration
        // NOTE: If topic already exists, Kafka will return an error
        // We use error handling to gracefully handle this scenario
        try {
            await admin.createTopics({
                topics: [
                    {
                        topic: 'test-topic',           // Topic name
                        numPartitions: 2,               // Number of partitions for parallel processing
                        // replicationFactor: 1,         // (Optional) For single broker setup
                    }
                ]
            });
            console.log('✓ Topic "test-topic" created successfully');
        } catch (error) {
            // This error occurs when the topic already exists
            // It's not a fatal error - the topic is already there and ready to use
            if (error.message.includes('already exists')) {
                console.log('ℹ Topic "test-topic" already exists (no action needed)');
            } else {
                // Re-throw if it's a different type of error
                throw error;
            }
        }
        
        // Step 3: Fetch and display all topics (to verify creation or existing)
        const topics = await admin.listTopics();
        console.log('\n📋 Topics in cluster:', topics);
        
        // Display topic details
        const topicMetadata = await admin.fetchTopicMetadata({ topics: ['test-topic'] });
        console.log('\n📊 test-topic Details:');
        topicMetadata.topics.forEach(topic => {
            console.log(`  - Topic: ${topic.name}`);
            console.log(`  - Partitions: ${topic.partitions.length}`);
            topic.partitions.forEach(partition => {
                console.log(`    - Partition ${partition.partitionId}`);
            });
        });
        
    } catch (error) {
        console.error('❌ Admin Error:', error.message);
    } finally {
        // IMPORTANT: Always disconnect to close the connection
        await admin.disconnect();
        console.log('\n✓ Admin disconnected');
    }
}

// Execute the run function
run();