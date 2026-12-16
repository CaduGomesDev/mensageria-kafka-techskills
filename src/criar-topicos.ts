import { kafka } from './kafka'

async function main() {
  const admin = kafka.admin()
  await admin.connect()
  try {
    const criado = await admin.createTopics({ topics: [{ topic: 'pedidos-v2', numPartitions: 3 }] })
    console.log(criado ? 'Tópico pedidos-v2 criado com 3 partições' : 'Tópico pedidos-v2 já existe')
  } finally {
    await admin.disconnect()
  }
}

main()
