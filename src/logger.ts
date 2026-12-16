import 'dotenv/config'
import pino from 'pino'

const consumidor = process.env.NOME_CONSUMIDOR

export const logger = pino({
  base: consumidor ? { consumidor } : null,
  formatters: { level: (label) => ({ level: label }) },
  transport: process.env.LOG_PRETTY === 'true' ? { target: 'pino-pretty' } : undefined,
})
