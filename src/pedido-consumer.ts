import { kafka } from './kafka'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'pedidos-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'pedidos', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const pedido = JSON.parse(message.value!.toString())
      console.log(`Pedido ${pedido.id} recebido | cliente: ${pedido.cliente} | valor: R$ ${pedido.valor}`)
    },
  })
}

main()
