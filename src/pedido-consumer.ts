import { kafka } from './kafka'
import { lerPedido } from './pedido'
import { conectarProdutor, motivo, processarPagamento, produtor, tratarFalha } from './processamento'
import { desconectarAoSair } from './util'

const nome = process.env.NOME_CONSUMIDOR ?? 'pedidos'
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
      console.log(`[${nome}] ${topic} | partição ${partition} | offset ${message.offset} | key=${message.key?.toString()}`)
      const lido = lerPedido(bruto)
      if ('erro' in lido) {
        console.error(`[${nome}] [ERRO] Mensagem inválida: ${lido.erro} | payload: ${bruto}`)
        return
      }
      const { pedido } = lido
      if (processados.has(pedido.id)) {
        console.log(`[${nome}] Pedido ${pedido.id} já processado, ignorando`)
        return
      }
      console.log(`[${nome}] Pedido ${pedido.id} recebido | cliente: ${pedido.cliente} | valor: R$ ${pedido.valor}`)
      try {
        await processarPagamento(pedido)
        processados.add(pedido.id)
        console.log(`[${nome}] Pedido ${pedido.id} processado com sucesso`)
      } catch (erro) {
        console.error(`[${nome}] Falha ao processar ${pedido.id}: ${motivo(erro)}`)
        await tratarFalha(pedido, 0, erro, nome)
      }
    },
  })
}

main()
