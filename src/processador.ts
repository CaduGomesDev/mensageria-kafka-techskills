import express from 'express'
import { logger } from './logger'
import { textoMetricas } from './metricas'
import { iniciarPedidoConsumer } from './pedido-consumer'
import { produtor } from './processamento'
import { iniciarRetryConsumer } from './retry-consumer'
import { desconectarAoSair } from './util'

async function main() {
  const consumidores = await Promise.all([iniciarPedidoConsumer(), iniciarRetryConsumer()])
  desconectarAoSair(...consumidores, produtor)

  const app = express()
  app.get('/metrics', (_req, res) => {
    res.type('text/plain; version=0.0.4').send(textoMetricas())
  })
  const porta = Number(process.env.METRICS_PORT ?? 9100)
  app.listen(porta, () => logger.info({ porta }, 'métricas em /metrics'))
}

main()
