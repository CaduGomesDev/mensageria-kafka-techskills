import { CompressionTypes } from 'kafkajs'
import { kafka } from './kafka'
import { logger } from './logger'

const mensagens: unknown[] = [
  { id: 'pedido-001', valor: 250, cliente: 'cliente-xyz' },
  { id: 'pedido-002', cliente: 'cliente-abc' },
  'pedido sem formato',
  { id: 'pedido-004', valor: 40, cliente: 'cliente-def' },
  { id: 'pedido-005', valor: 89.9, cliente: 'cliente-abc' },
  { id: 'pedido-006', valor: -10, cliente: 'cliente-ghi' },
  { id: 'pedido-007', valor: 1500, cliente: 'cliente-xyz' },
  { id: 'pedido-010', valor: 120, cliente: 'cliente-xyz' },
  { id: 'pedido-010', valor: 120, cliente: 'cliente-xyz' },
  { id: 'pedido-010', valor: 120, cliente: 'cliente-xyz' },
]

const topico = process.env.TOPICO_PEDIDOS ?? 'pedidos'
const quantidade = Number(process.argv[2] ?? 0)

const exemplos = () =>
  mensagens.map((mensagem: any) => ({
    key: mensagem?.id ?? null,
    value: typeof mensagem === 'string' ? mensagem : JSON.stringify(mensagem),
  }))

function lote(total: number) {
  const rodada = Date.now().toString(36).slice(-4)
  return Array.from({ length: total }, (_, i) => {
    const cliente = `cliente-${(i % 5) + 1}`
    const pedido = { id: `pedido-${rodada}-${String(i + 1).padStart(3, '0')}`, valor: 10 + (i % 90) * 10, cliente }
    return { key: cliente, value: JSON.stringify(pedido) }
  })
}

async function main() {
  const producer = kafka.producer()
  await producer.connect()
  const lista = quantidade > 0 ? lote(quantidade) : exemplos()
  await producer.send({ topic: topico, compression: CompressionTypes.GZIP, messages: lista })
  lista.forEach(({ key }) => logger.info({ topic: topico, key }, 'mensagem enviada'))
  await producer.disconnect()
}

main()
