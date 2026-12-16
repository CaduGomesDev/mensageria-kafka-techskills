import type { Logger } from 'pino'
import { kafka } from './kafka'
import type { Pedido } from './pedido'

export const produtor = kafka.producer()
let conexao: Promise<void> | undefined
export const conectarProdutor = () => (conexao ??= produtor.connect())

export const MAX_TENTATIVAS = 3
const taxaFalha = Number(process.env.TAXA_FALHA ?? 0.3)

export async function processarPagamento(pedido: Pedido) {
  if (pedido.valor > 1000 || Math.random() < taxaFalha) throw new Error('serviço de pagamento indisponível')
}

const motivo = (erro: unknown) => (erro instanceof Error ? erro.message : String(erro))

export async function tratarFalha(pedido: Pedido, tentativas: number, erro: unknown, log: Logger) {
  if (tentativas >= MAX_TENTATIVAS) {
    const falha = { pedido, tentativas, erro: motivo(erro), falhouEm: new Date().toISOString() }
    await produtor.send({ topic: 'pedidos-dlq', messages: [{ key: pedido.id, value: JSON.stringify(falha) }] })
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
