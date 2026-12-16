export type Pedido = { id: string; valor: number; cliente: string }

export function validarPedido(dados: any): string[] {
  const erros: string[] = []
  if (!dados?.id) erros.push('campo "id" ausente')
  if (dados?.valor === undefined) erros.push('campo "valor" ausente')
  else if (typeof dados.valor !== 'number' || dados.valor <= 0) erros.push('"valor" deve ser um número maior que zero')
  return erros
}

export function lerPedido(bruto: string): { pedido: Pedido } | { erro: string } {
  let dados
  try {
    dados = JSON.parse(bruto)
  } catch {
    return { erro: 'JSON malformado' }
  }
  const erros = validarPedido(dados)
  return erros.length ? { erro: erros.join(', ') } : { pedido: dados }
}
