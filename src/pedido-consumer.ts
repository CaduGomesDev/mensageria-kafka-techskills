import { kafka } from './kafka'
import { logger } from './logger'
import { lerPedido } from './pedido'
import { conectarProdutor, processarPagamento, produtor, tratarFalha } from './processamento'
import { desconectarAoSair } from './util'

const processados = new Set<string>()

async function main() {
  await conectarProdutor()
  const consumer = kafka.consumer({ groupId: process.env.GROUP_ID ?? 'pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: process.env.TOPICO_PEDIDOS ?? 'pedidos', fromBeginning: true })
  desconectarAoSair(consumer, produtor)
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const bruto = message.value?.toString() ?? ''
      const contexto = logger.child({ topic, partition, offset: message.offset, key: message.key?.toString() })
      const lido = lerPedido(bruto)
      if ('erro' in lido) {
        contexto.error({ erro: lido.erro, payload: bruto }, 'mensagem inválida')
        return
      }
      const { pedido } = lido
      const log = contexto.child({ pedidoId: pedido.id })
      if (processados.has(pedido.id)) {
        log.info('pedido já processado, ignorando')
        return
      }
      log.info({ cliente: pedido.cliente, valor: pedido.valor }, 'mensagem recebida')
      try {
        await processarPagamento(pedido)
        processados.add(pedido.id)
        log.info('mensagem processada')
      } catch (erro) {
        await tratarFalha(pedido, 0, erro, log)
      }
    },
  })
}

main()
