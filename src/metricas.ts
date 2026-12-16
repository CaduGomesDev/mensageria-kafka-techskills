export const metricas = { processadas: 0, erros: 0, dlq: 0 }

const definicoes = [
  ['mensagens_processadas_total', 'Mensagens processadas com sucesso', 'processadas'],
  ['mensagens_com_erro_total', 'Mensagens com erro (inválidas ou com falha no processamento)', 'erros'],
  ['mensagens_dlq_total', 'Mensagens enviadas para a DLQ', 'dlq'],
] as const

export const textoMetricas = () =>
  definicoes
    .map(([nome, ajuda, chave]) => `# HELP ${nome} ${ajuda}\n# TYPE ${nome} counter\n${nome} ${metricas[chave]}\n`)
    .join('')
