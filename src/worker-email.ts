import { kafka } from './kafka'
import { desconectarAoSair, esperar } from './util'

type Email = { para: string; assunto: string; corpo: string }

async function main() {
  const consumer = kafka.consumer({ groupId: 'email-workers' })
  await consumer.connect()
  await consumer.subscribe({ topic: 'email-enviar', fromBeginning: true })
  desconectarAoSair(consumer)
  await consumer.run({
    eachMessage: async ({ message }) => {
      const email: Email = JSON.parse(message.value!.toString())
      const inicio = Date.now()
      console.log(`[worker-email] Enviando e-mail para ${email.para}: "${email.assunto}"`)
      await esperar(2000)
      console.log(`[worker-email] E-mail enviado para ${email.para} (${Date.now() - inicio} ms)`)
    },
  })
}

main()
