import { kafka } from './kafka'
import { logger } from './logger'
import { desconectarAoSair } from './util'

type NivelLog = 'info' | 'warn' | 'error'

const exemplos: { nivel: NivelLog; mensagem: string; servico: string }[] = [
  { nivel: 'info', mensagem: 'Pedido criado', servico: 'api-pedidos' },
  { nivel: 'info', mensagem: 'Usuário autenticado', servico: 'api-auth' },
  { nivel: 'warn', mensagem: 'Tempo de resposta acima de 2s', servico: 'api-pedidos' },
  { nivel: 'warn', mensagem: 'Estoque baixo para o produto 42', servico: 'api-estoque' },
  { nivel: 'error', mensagem: 'Falha ao conectar no gateway', servico: 'api-pagamentos' },
]

const producer = kafka.producer()

async function enviarLog(nivel: NivelLog, mensagem: string, servico = 'api-pedidos') {
  const log = { nivel, mensagem, servico, timestamp: new Date().toISOString() }
  await producer.send({ topic: 'logs-app', messages: [{ value: JSON.stringify(log) }] })
  logger.info({ topic: 'logs-app', log }, 'mensagem enviada')
}

async function main() {
  await producer.connect()
  desconectarAoSair(producer)
  setInterval(() => {
    const { nivel, mensagem, servico } = exemplos[Math.floor(Math.random() * exemplos.length)]
    enviarLog(nivel, mensagem, servico).catch((erro) => logger.error({ erro: erro.message }, 'falha ao enviar log'))
  }, 1000)
}

main()
