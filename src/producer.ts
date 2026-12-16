import { kafka } from './kafka'
import { logger } from './logger'
import { esperar } from './util'

async function main() {
  const producer = kafka.producer()
  await producer.connect()
  for (let i = 1; i <= 5; i++) {
    const mensagem = { id: `msg-${i}`, conteudo: 'Olá, Kafka!', timestamp: new Date().toISOString() }
    await producer.send({ topic: 'mensagens-exemplo', messages: [{ value: JSON.stringify(mensagem) }] })
    logger.info({ topic: 'mensagens-exemplo', mensagem }, 'mensagem enviada')
    await esperar(1000)
  }
  await producer.disconnect()
}

main()
