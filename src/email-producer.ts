import { kafka } from './kafka'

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
  console.log(`${destinatarios.length} e-mails publicados em email-enviar`)
  await producer.disconnect()
}

main()
