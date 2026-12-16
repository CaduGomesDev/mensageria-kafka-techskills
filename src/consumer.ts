import { kafka } from './kafka'
import { desconectarAoSair } from './util'

async function main() {
  const consumer = kafka.consumer({ groupId: 'mensagens-group' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'mensagens-exemplo', fromBeginning: true })
  desconectarAoSair(consumer)
  console.log('Consumidor conectado. Aguardando mensagens...')
  await consumer.run({
    eachMessage: async ({ message }) => {
      console.log('Mensagem recebida:', JSON.parse(message.value!.toString()))
    },
  })
}

main()
