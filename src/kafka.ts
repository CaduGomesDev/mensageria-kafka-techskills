import { Kafka } from 'kafkajs'

export const kafka = new Kafka({ clientId: 'mensageria-app', brokers: ['localhost:9092'] })
