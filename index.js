const { Kafka } = require('kafkajs');
const moment = require('moment-timezone');
require('dotenv').config();

// Kafka configuration
const kafka = new Kafka({
    clientId: 'sensor-data-producer',
    brokers: ["my-cluster-kafka-bootstrap.kafka:9092"],
    sasl: {
        mechanism: "scram-sha-512",
        username: process.env.KAFKA_SASL_USERNAME,
        password: process.env.KAFKA_SASL_PASSWORD,
    },
});

const producer = kafka.producer();
const topic = process.env.KAFKA_TOPIC;

async function publishMessage() {
    try {
        await producer.connect();
        console.log("Connected to Kafka broker");

        setInterval(async () => {
            const message = generateSensorData();
            
          await producer.send({
                topic: topic,
                messages: [{
                    key: message.device_id, // or any logic to generate a key
                    value: JSON.stringify(message)
                }],
            });


            console.log("Published sensor data to Kafka:", message);
        }, 5000);
    } catch (error) {
        console.error("Error publishing message:", error);
    }
}
function generateSensorData() {
    return {
        vehicleID: "VH-1001",
        speed: Math.floor(Math.random() * 120), // 0–120 km/h
        fuelLevel: Math.floor(Math.random() * 100), // 0–100 %
        latitude: (12.90 + Math.random() * 0.1).toFixed(6),
        longitude: (77.50 + Math.random() * 0.1).toFixed(6),
        engineTemp: (70 + Math.random() * 30).toFixed(2), // 70–100 °C
        timestamp: moment().utc().format()
    };
}

// Start publishing sensor data to Kafka
publishMessage();
