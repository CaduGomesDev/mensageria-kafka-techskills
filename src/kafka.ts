import 'dotenv/config'
import { Kafka } from 'kafkajs'

function variavel(nome: string) {
  const valor = process.env[nome]?.trim()
  if (!valor) throw new Error(`Variável de ambiente obrigatória ausente: ${nome}. Confira o arquivo .env`)
  return valor
}

export const kafka = new Kafka({
  clientId: variavel('KAFKA_CLIENT_ID'),
  brokers: variavel('KAFKA_BROKERS').split(',').map((broker) => broker.trim()),
})
