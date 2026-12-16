import { kafka } from './kafka'
import { logger } from './logger'
import { metricas } from './metricas'
import { lerPedido } from './pedido'
import { concluirPedido, conectarProdutor, produtor, tratarFalha } from './processamento'
import { desconectarAoSair } from './util'

export async function iniciarPedidoConsumer() {
  await conectarProdutor()
  const consumer = kafka.consumer({ groupId: process.env.GROUP_ID ?? 'pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: process.env.TOPICO_PEDIDOS ?? 'pedidos', fromBeginning: true })
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const bruto = message.value?.toString() ?? ''
      const contexto = logger.child({ topic, partition, offset: message.offset, key: message.key?.toString() })
      const lido = lerPedido(bruto)
      if ('erro' in lido) {
        metricas.erros++
        contexto.error({ erro: lido.erro, payload: bruto }, 'mensagem inválida')
        return
      }
      const { pedido } = lido
      const log = contexto.child({ pedidoId: pedido.id })
      log.info({ cliente: pedido.cliente, valor: pedido.valor }, 'mensagem recebida')
      try {
        await concluirPedido(pedido, log)
      } catch (erro) {
        await tratarFalha(pedido, 0, erro, log)
      }
    },
  })
  return consumer
}

if (require.main === module) iniciarPedidoConsumer().then((consumer) => desconectarAoSair(consumer, produtor))
