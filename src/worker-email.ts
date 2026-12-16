import { kafka } from './kafka'
import { logger } from './logger'
import { desconectarAoSair, esperar } from './util'

type Email = { pedidoId?: string; para: string; assunto: string; corpo: string }

const enviados = new Set<string>()

async function main() {
  const consumer = kafka.consumer({ groupId: 'email-workers' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'email-enviar', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const contexto = logger.child({ topic, partition, offset: message.offset })
      let email: Email
      try {
        email = JSON.parse(message.value!.toString())
      } catch {
        contexto.error({ payload: message.value?.toString() }, 'mensagem inválida')
        return
      }
      const log = contexto.child({ pedidoId: email.pedidoId, para: email.para })
      if (email.pedidoId && enviados.has(email.pedidoId)) {
        log.info('e-mail já enviado, ignorando')
        return
      }
      const inicio = Date.now()
      log.info({ assunto: email.assunto }, 'enviando e-mail')
      await esperar(2000)
      if (email.pedidoId) enviados.add(email.pedidoId)
      log.info({ duracaoMs: Date.now() - inicio }, 'mensagem processada')
    },
  })
}

main()
