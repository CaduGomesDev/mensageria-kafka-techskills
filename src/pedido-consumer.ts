import { kafka } from './kafka'
import { lerPedido } from './pedido'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'pedidos', fromBeginning: true })
  desconectarAoSair(consumer)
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
    },
  })
}

main()
