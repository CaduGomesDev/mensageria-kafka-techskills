import { kafka } from './kafka'
import { logger } from './logger'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'dlq-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'pedidos-dlq', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const { pedido, tentativas, erro, falhouEm } = JSON.parse(message.value!.toString())
      logger.error({ topic, partition, offset: message.offset, pedidoId: pedido.id, pedido, tentativas, erro, falhouEm }, 'pedido na DLQ')
    },
  })
}

main()
