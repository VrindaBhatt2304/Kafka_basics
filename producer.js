const {kafka} = require('./client');
const readline = require('readline');
const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout  
});

async function init(){
    const producer = kafka.producer();
        console.log('Connecting to Kafka producer...');

        await producer.connect();
        console.log('Connected to Kafka producer');

        rl.setPrompt('Enter a message to send to Kafka (or type "exit" to quit): ');
        rl.prompt();
        
        rl.on('line', async (input) => {
            if (input.toLowerCase() === 'exit') {
                rl.close();
                await producer.disconnect();
                console.log('Disconnected from Kafka producer');
                return;
            }
            const [riderName, location] = input.split(' ');
            await producer.send({   
                topic: 'rider-updates',
                messages: [
                    {
                        partition: location.toLowerCase() === 'north' ? 0 : 1,
                        key: "location-update",
                        value: JSON.stringify({ name: riderName, location: location }),
                    }
                ],
                });
        }).on('close', async () => {

        producer.disconnect();
        console.log('Disconnected from Kafka producer');
        });
};

init();