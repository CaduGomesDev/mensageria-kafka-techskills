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

export const motivo = (erro: unknown) => (erro instanceof Error ? erro.message : String(erro))

export async function tratarFalha(pedido: Pedido, tentativas: number, erro: unknown, origem: string) {
  if (tentativas >= MAX_TENTATIVAS) {
    const falha = { pedido, tentativas, erro: motivo(erro), falhouEm: new Date().toISOString() }
    await produtor.send({ topic: 'pedidos-dlq', messages: [{ key: pedido.id, value: JSON.stringify(falha) }] })
    console.error(`[${origem}] Pedido ${pedido.id} enviado para a DLQ após ${tentativas} tentativas`)
    return
  }
  const proxima = tentativas + 1
  await produtor.send({
    topic: 'retry-pedidos',
    messages: [{ key: pedido.id, value: JSON.stringify(pedido), headers: { tentativas: String(proxima) } }],
  })
  console.log(`[${origem}] Pedido ${pedido.id} enviado para retry (tentativa ${proxima})`)
}
