import { kafka } from './kafka'

const pedidos = [
  { id: 'pedido-001', valor: 250, cliente: 'cliente-xyz' },
  { id: 'pedido-002', valor: 89.9, cliente: 'cliente-abc' },
  { id: 'pedido-003', valor: 40, cliente: 'cliente-def' },
  { id: 'pedido-004', valor: 120, cliente: 'cliente-ghi' },
  { id: 'pedido-005', valor: 560, cliente: 'cliente-jkl' },
]

async function main() {
  const producer = kafka.producer()
  await producer.connect()
  await producer.send({
    topic: 'pedidos',
    messages: pedidos.map((pedido) => ({ key: pedido.id, value: JSON.stringify(pedido) })),
  })
  pedidos.forEach((pedido) => console.log(`Pedido ${pedido.id} enviado`))
  await producer.disconnect()
}

main()
