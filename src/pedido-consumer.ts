import { kafka } from './kafka'
import { lerPedido } from './pedido'
import { conectarProdutor, enviarParaRetry, motivo, processarPagamento, produtor } from './processamento'
import { desconectarAoSair } from './util'

async function main() {
  await conectarProdutor()
  const consumer = kafka.consumer({ groupId: 'pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'pedidos', fromBeginning: true })
  desconectarAoSair(consumer, produtor)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const bruto = message.value?.toString() ?? ''
      const lido = lerPedido(bruto)
      if ('erro' in lido) {
        console.error(`[ERRO] Mensagem inválida: ${lido.erro} | payload: ${bruto}`)
        return
      }
      const { pedido } = lido
      console.log(`Pedido ${pedido.id} recebido | cliente: ${pedido.cliente} | valor: R$ ${pedido.valor}`)
      try {
        await processarPagamento(pedido)
        console.log(`[pedidos] Pedido ${pedido.id} processado com sucesso`)
      } catch (erro) {
        console.error(`[pedidos] Falha ao processar ${pedido.id}: ${motivo(erro)}`)
        await enviarParaRetry(pedido, 1)
        console.log(`[pedidos] Pedido ${pedido.id} enviado para retry (tentativa 1)`)
      }
    },
  })
}

main()
