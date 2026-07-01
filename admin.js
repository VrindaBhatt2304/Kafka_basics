const {kafka} = require('./client.js');

async function init() {
    const admin = kafka.admin();
    try {
        console.log('Connecting to Kafka admin...');
        await admin.connect();
        console.log('Connected to Kafka admin');

        console.log('Creating topic...');
        const created = await admin.createTopics({
            topics: [
                {
                    topic: 'rider-updates',
                    numPartitions: 2,
                },
            ],
        });
        console.log('Topic created:', created);
    } catch (err) {
        console.error('Kafka admin error:', err);
    } finally {
        try {
            await admin.disconnect();
            console.log('Disconnected from Kafka admin');
        } catch (disErr) {
            console.error('Error disconnecting admin:', disErr);
        }
    }
}

init();