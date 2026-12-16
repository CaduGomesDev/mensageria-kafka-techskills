import { kafka } from './kafka'
import { logger } from './logger'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'mensagens-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'mensagens-exemplo', fromBeginning: true })
  desconectarAoSair(consumer)
  logger.info('consumidor conectado, aguardando mensagens')
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const mensagem = JSON.parse(message.value!.toString())
      logger.info({ topic, partition, offset: message.offset, mensagem }, 'mensagem recebida')
    },
  })
}

main()
