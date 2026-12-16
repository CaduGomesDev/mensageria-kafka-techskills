export const esperar = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

export function desconectarAoSair(...clientes: { disconnect(): Promise<void> }[]) {
  const sair = async () => {
    await Promise.all(clientes.map((cliente) => cliente.disconnect()))
    process.exit(0)
  }
  process.once('SIGINT', sair)
  process.once('SIGTERM', sair)
}
