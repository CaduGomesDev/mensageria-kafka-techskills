import { kafka } from './kafka'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'dlq-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'pedidos-dlq', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const falha = JSON.parse(message.value!.toString())
      console.log(
        [
          `[DLQ] Pedido ${falha.pedido.id} (cliente ${falha.pedido.cliente}, R$ ${falha.pedido.valor})`,
          `      tentativas: ${falha.tentativas} | erro: ${falha.erro} | falhou em: ${falha.falhouEm}`,
        ].join('\n'),
      )
    },
  })
}

main()
