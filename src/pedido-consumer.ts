import { kafka } from './kafka'
import { lerPedido } from './pedido'
import { conectarProdutor, motivo, processarPagamento, produtor, tratarFalha } from './processamento'
import { desconectarAoSair } from './util'

const processados = new Set<string>()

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
      if (processados.has(pedido.id)) {
        console.log(`Pedido ${pedido.id} já processado, ignorando`)
        return
      }
      console.log(`Pedido ${pedido.id} recebido | cliente: ${pedido.cliente} | valor: R$ ${pedido.valor}`)
      try {
        await processarPagamento(pedido)
        processados.add(pedido.id)
        console.log(`[pedidos] Pedido ${pedido.id} processado com sucesso`)
      } catch (erro) {
        console.error(`[pedidos] Falha ao processar ${pedido.id}: ${motivo(erro)}`)
        await tratarFalha(pedido, 0, erro, 'pedidos')
      }
    },
  })
}

main()
