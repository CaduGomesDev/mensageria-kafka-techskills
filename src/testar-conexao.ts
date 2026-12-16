import { kafka } from './kafka'

async function main() {
  const admin = kafka.admin()
  console.log('Conectando ao Kafka...')
  try {
    await admin.connect()
    console.log('Conexão estabelecida com sucesso!')
    console.log('Tópicos existentes:', await admin.listTopics())
  } catch (erro) {
    console.error('Não foi possível conectar ao Kafka:', (erro as Error).message)
    process.exitCode = 1
  } finally {
    await admin.disconnect()
  }
}

main()
