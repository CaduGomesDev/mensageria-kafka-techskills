import { kafka } from './kafka'
import type { Pedido } from './pedido'
import { motivo, processarPagamento } from './processamento'
import { desconectarAoSair, esperar } from './util'

const esperaMs = Number(process.env.ESPERA_RETRY_MS ?? 3000)

async function main() {
  const consumer = kafka.consumer({ groupId: 'retry-pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'retry-pedidos', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const pedido: Pedido = JSON.parse(message.value!.toString())
      const tentativas = Number(message.headers?.tentativas?.toString() ?? 1)
      await esperar(esperaMs)
      console.log(`[retry] Reprocessando ${pedido.id} (tentativa ${tentativas})...`)
      try {
        await processarPagamento(pedido)
        console.log(`[retry] Pedido ${pedido.id} processado com sucesso`)
      } catch (erro) {
        console.error(`[retry] Falha ao reprocessar ${pedido.id}: ${motivo(erro)}`)
      }
    },
  })
}

main()
