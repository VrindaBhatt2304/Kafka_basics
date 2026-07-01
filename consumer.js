const {kafka} = require('./client');
const group =process.argv[2];

async function init(){
    const consumer = kafka.consumer({ groupId: group });
    await consumer.connect();
    console.log('Connected to Kafka consumer');
    
    await consumer.subscribe({ topic: 'rider-updates', fromBeginning: true });
    console.log('Subscribed to topic: rider-updates');

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            console.log('CONSUMER RECEIVED A MESSAGE : ');
            console.log(`TOPIC: ${topic}, PART: ${partition}, GROUP: ${group}`);
            console.log(`KEY: ${message.key.toString()}, VALUE: ${message.value.toString()}`);
        },
    });

};

init();