import { kafka } from './kafka'
import type { Pedido } from './pedido'

export const produtor = kafka.producer()
let conexao: Promise<void> | undefined
export const conectarProdutor = () => (conexao ??= produtor.connect())

const taxaFalha = Number(process.env.TAXA_FALHA ?? 0.3)

export async function processarPagamento(pedido: Pedido) {
  if (pedido.valor > 1000 || Math.random() < taxaFalha) throw new Error('serviço de pagamento indisponível')
}

export const motivo = (erro: unknown) => (erro instanceof Error ? erro.message : String(erro))

export async function enviarParaRetry(pedido: Pedido, tentativa: number) {
  await produtor.send({
    topic: 'retry-pedidos',
    messages: [{ key: pedido.id, value: JSON.stringify(pedido), headers: { tentativas: String(tentativa) } }],
  })
}
