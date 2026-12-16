import { kafka } from './kafka'
import { logger } from './logger'
import type { Pedido } from './pedido'
import { concluirPedido, conectarProdutor, produtor, tratarFalha } from './processamento'
import { desconectarAoSair, esperar } from './util'

const esperaMs = Number(process.env.ESPERA_RETRY_MS ?? 3000)

export async function iniciarRetryConsumer() {
  await conectarProdutor()
  const consumer = kafka.consumer({ groupId: 'retry-pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'retry-pedidos', fromBeginning: true })
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const pedido: Pedido = JSON.parse(message.value!.toString())
      const tentativas = Number(message.headers?.tentativas?.toString() ?? 1)
      const log = logger.child({ topic, partition, offset: message.offset, pedidoId: pedido.id, tentativas })
      await esperar(esperaMs)
      log.info('reprocessando pedido')
      try {
        await concluirPedido(pedido, log)
      } catch (erro) {
        await tratarFalha(pedido, tentativas, erro, log)
      }
    },
  })
  return consumer
}

if (require.main === module) iniciarRetryConsumer().then((consumer) => desconectarAoSair(consumer, produtor))
