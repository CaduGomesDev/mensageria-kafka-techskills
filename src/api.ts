import { randomUUID } from 'node:crypto'
import express from 'express'
import { kafka } from './kafka'
import { logger } from './logger'

const app = express()
const producer = kafka.producer()
app.use(express.json())

app.post('/pedidos', async (req, res) => {
  const { valor, cliente } = req.body ?? {}
  if (typeof valor !== 'number' || valor <= 0 || typeof cliente !== 'string' || !cliente.trim()) {
    res.status(400).json({ erro: 'Informe "valor" (número maior que zero) e "cliente" (texto)' })
    return
  }
  const pedido = { id: randomUUID(), valor, cliente }
  await producer.send({ topic: 'pedidos', messages: [{ key: pedido.id, value: JSON.stringify(pedido) }] })
  logger.info({ topic: 'pedidos', pedidoId: pedido.id }, 'mensagem enviada')
  res.status(202).json({ id: pedido.id, status: 'recebido' })
})

async function main() {
  await producer.connect()
  const porta = Number(process.env.PORT ?? 3000)
  app.listen(porta, () => logger.info({ porta }, 'API no ar'))
}

main()
