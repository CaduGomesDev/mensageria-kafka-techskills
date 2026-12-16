import { appendFile } from 'node:fs/promises'
import { kafka } from './kafka'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'logs-auditoria' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'logs-app', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const log = JSON.parse(message.value!.toString())
      await appendFile('logs.txt', `[${log.timestamp}] [${log.nivel.toUpperCase()}] ${log.servico}: ${log.mensagem}\n`)
    },
  })
}

main()
