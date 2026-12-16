import { iniciarPedidoConsumer } from './pedido-consumer'
import { produtor } from './processamento'
import { iniciarRetryConsumer } from './retry-consumer'
import { desconectarAoSair } from './util'

async function main() {
  const consumidores = await Promise.all([iniciarPedidoConsumer(), iniciarRetryConsumer()])
  desconectarAoSair(...consumidores, produtor)
}

main()
