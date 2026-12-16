import type { Logger } from 'pino'
import { kafka } from './kafka'
import { metricas } from './metricas'
import type { Pedido } from './pedido'

export const produtor = kafka.producer()
let conexao: Promise<void> | undefined
export const conectarProdutor = () => (conexao ??= produtor.connect())

export const MAX_TENTATIVAS = 3
const taxaFalha = Number(process.env.TAXA_FALHA ?? 0.3)

const processados = new Set<string>()

async function processarPagamento(pedido: Pedido) {
  if (pedido.valor > 1000 || Math.random() < taxaFalha) throw new Error('serviço de pagamento indisponível')
}

export async function concluirPedido(pedido: Pedido, log: Logger) {
  if (processados.has(pedido.id)) {
    log.info('pedido já processado, ignorando')
    return
  }
  await processarPagamento(pedido)
  const email = {
    pedidoId: pedido.id,
    para: `${pedido.cliente}@exemplo.com`,
    assunto: 'Pedido confirmado',
    corpo: `Seu pedido ${pedido.id} de R$ ${pedido.valor} foi confirmado.`,
  }
  await produtor.send({ topic: 'email-enviar', messages: [{ key: pedido.id, value: JSON.stringify(email) }] })
  processados.add(pedido.id)
  metricas.processadas++
  log.info('mensagem processada')
}

const motivo = (erro: unknown) => (erro instanceof Error ? erro.message : String(erro))

export async function tratarFalha(pedido: Pedido, tentativas: number, erro: unknown, log: Logger) {
  metricas.erros++
  if (tentativas >= MAX_TENTATIVAS) {
    const falha = { pedido, tentativas, erro: motivo(erro), falhouEm: new Date().toISOString() }
    await produtor.send({ topic: 'pedidos-dlq', messages: [{ key: pedido.id, value: JSON.stringify(falha) }] })
    metricas.dlq++
    log.error({ tentativas, erro: falha.erro }, 'pedido enviado para a DLQ')
    return
  }
  const proxima = tentativas + 1
  await produtor.send({
    topic: 'retry-pedidos',
    messages: [{ key: pedido.id, value: JSON.stringify(pedido), headers: { tentativas: String(proxima) } }],
  })
  log.warn({ tentativas: proxima, erro: motivo(erro) }, 'pedido enviado para retry')
}
