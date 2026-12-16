import { kafka } from './kafka'
import { logger } from './logger'
import { desconectarAoSair, esperar } from './util'

type Email = { pedidoId?: string; para: string; assunto: string; corpo: string }

async function main() {
  const consumer = kafka.consumer({ groupId: 'email-workers' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'email-enviar', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const email: Email = JSON.parse(message.value!.toString())
      const log = logger.child({ topic, partition, offset: message.offset, pedidoId: email.pedidoId, para: email.para })
      const inicio = Date.now()
      log.info({ assunto: email.assunto }, 'enviando e-mail')
      await esperar(2000)
      log.info({ duracaoMs: Date.now() - inicio }, 'mensagem processada')
    },
  })
}

main()
