import { kafka } from './kafka'
import { logger } from './logger'

const destinatarios = ['ana', 'bruno', 'carla', 'diego', 'elisa']

async function main() {
  const producer = kafka.producer()
  await producer.connect()
  await producer.send({
    topic: 'email-enviar',
    messages: destinatarios.map((nome) => ({
      value: JSON.stringify({ para: `${nome}@exemplo.com`, assunto: 'Pedido confirmado', corpo: `Olá, ${nome}! Seu pedido foi confirmado.` }),
    })),
  })
  logger.info({ topic: 'email-enviar', total: destinatarios.length }, 'mensagem enviada')
  await producer.disconnect()
}

main()
