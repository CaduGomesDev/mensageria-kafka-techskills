import { kafka } from './kafka'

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

const chave = (mensagem: any) => mensagem?.id ?? null
const valor = (mensagem: unknown) => (typeof mensagem === 'string' ? mensagem : JSON.stringify(mensagem))

async function main() {
  const producer = kafka.producer()
  await producer.connect()
  await producer.send({
    topic: 'pedidos',
    messages: mensagens.map((mensagem) => ({ key: chave(mensagem), value: valor(mensagem) })),
  })
  console.log(`${mensagens.length} mensagens enviadas para o tópico pedidos`)
  await producer.disconnect()
}

main()
