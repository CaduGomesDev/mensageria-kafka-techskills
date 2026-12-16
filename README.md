# Mensageria na Prática: Kafka + TypeScript

Sistema de pedidos assíncrono com Kafka, KafkaJS e TypeScript, construído exercício a exercício (um commit por exercício).

## Fluxo

```
POST /pedidos --> [pedidos] --> processador --> [email-enviar] --> worker-email
                                    |
                                 falhou
                                    v
                            [retry-pedidos] --(3 falhas)--> [pedidos-dlq]
```

1. **API** (`src/api.ts`): valida o corpo, gera o id, publica em `pedidos` e responde `202` na hora.
2. **Processador** (`src/processador.ts`): lê `pedidos`, valida, "processa o pagamento" e publica a confirmação em `email-enviar`. Em caso de falha, manda para `retry-pedidos`; depois de 3 tentativas, para `pedidos-dlq`. É idempotente pelo id do pedido.
3. **Worker de e-mail** (`src/worker-email.ts`): consome `email-enviar` e simula o envio (2 s), sem repetir e-mails do mesmo pedido.

Cada estágio é um processo separado. Todos os logs são JSON (pino) e levam o `pedidoId`, então dá para seguir um pedido do começo ao fim.

## Como rodar

Requisitos: Node.js 20+ e Docker.

```bash
npm install
cp .env.example .env
docker compose up -d
```

Pipeline completo, cada comando em um terminal:

```bash
npm run dev:api
npm run dev:processador
npm run dev:worker-email
npm run dev:dlq-consumer
```

```bash
curl -X POST http://localhost:3000/pedidos \
  -H "Content-Type: application/json" \
  -d '{"valor": 199.9, "cliente": "cliente-xyz"}'
```

Métricas do processador no formato do Prometheus:

```bash
curl http://localhost:9100/metrics
```

Pedidos acima de R$ 1000 sempre falham e terminam na DLQ; os demais falham aleatoriamente conforme `TAXA_FALHA` (padrão 0.3).

## Scripts

| Script | Exercício | O que faz |
| --- | --- | --- |
| `testar-conexao` | 02 | Conecta pelo admin e lista os tópicos |
| `dev:producer` / `dev:consumer` | 03, 04 | Mensagens de exemplo em `mensagens-exemplo` |
| `dev:pedido-producer` | 06, 07, 16, 18 | Sem argumento envia pedidos de exemplo (válidos, inválidos, um acima de R$ 1000 e um repetido 3 vezes). Com um número, envia um lote GZIP com keys de 5 clientes: `npm run dev:pedido-producer -- 1000` |
| `dev:pedido-consumer` | 06, 07, 10, 12, 15, 17 | Consumidor de pedidos sozinho |
| `dev:email-producer` / `dev:worker-email` | 08 | 5 e-mails de uma vez e o worker |
| `dev:api` | 09 | API REST na porta 3000 |
| `dev:retry-consumer` / `dev:dlq-consumer` | 10, 11 | Retries e leitura da DLQ |
| `dev:log-producer` / `dev:log-consumer` | 13, 14 | Logs em `logs-app` gravados em `logs.txt` |
| `criar-topicos` | 16 | Cria `pedidos-v2` com 3 partições |
| `dev:processador` | 20, extra | Consumidor de pedidos e de retries no mesmo processo, com `GET /metrics` na porta 9100 |
| `typecheck` | | Checa os tipos com `tsc` |

Variáveis opcionais, passadas na linha de comando: `NOME_CONSUMIDOR` (identifica o consumidor nos logs), `GROUP_ID` (grupo do consumidor de pedidos), `TOPICO_PEDIDOS` (padrão `pedidos`), `TAXA_FALHA`, `ESPERA_RETRY_MS`, `PORT`, `METRICS_PORT` e `LOG_PRETTY=true` (logs legíveis com pino-pretty).

```bash
npm run criar-topicos
TOPICO_PEDIDOS=pedidos-v2 NOME_CONSUMIDOR=consumidor-A npm run dev:pedido-consumer
TOPICO_PEDIDOS=pedidos-v2 NOME_CONSUMIDOR=consumidor-B npm run dev:pedido-consumer
TOPICO_PEDIDOS=pedidos-v2 npm run dev:pedido-producer -- 30
```

Para ver a idempotência sem falhas aleatórias no meio, rode o consumidor com `TAXA_FALHA=0`.

## Para refletir

**04. As mensagens enviadas com o consumidor desligado foram perdidas?**
Não. O Kafka guarda as mensagens no tópico e o grupo `mensagens-group` tem o seu offset salvo. Ao religar, o consumidor continua de onde parou e lê tudo o que chegou enquanto estava fora.

**08. Quanto tempo para 100 e-mails com um único worker? Como reduzir?**
Cerca de 200 segundos (100 × 2 s), pois o worker processa um por vez. Para reduzir: criar o tópico com mais partições e subir vários workers no mesmo grupo, ou processar vários e-mails em paralelo dentro do worker (`partitionsConsumedConcurrently` ou `eachBatch` com `Promise.all`).

**09. Por que 202 Accepted e não 201 Created?**
Porque a API só publicou o pedido no Kafka; ele ainda não foi processado nem criado de fato. O 202 diz que a requisição foi aceita para processamento posterior, que pode até falhar depois.

**11. O que fazer com as mensagens que chegam na DLQ?**
Monitorar e alertar a equipe, investigar a causa (bug, dado inválido, serviço fora do ar), corrigir e então reprocessar as mensagens (republicando no tópico original) ou descartá-las de forma registrada. A DLQ também serve de auditoria.

**12. O que acontece com o `Set` se o consumidor reiniciar? E com dois consumidores?**
Ao reiniciar, o `Set` é perdido e pedidos já processados podem ser processados de novo. Com dois consumidores, cada um tem o seu `Set` e nenhum enxerga o do outro. Em produção a marca de “já processado” precisa ficar fora do processo: uma chave única no banco (o `INSERT` falha se o pedido já existe) ou um `SET NX` com expiração no Redis.

**14. Um segundo consumidor de logs, com outro `groupId`, recebe todas as mensagens?**
Sim. Cada grupo de consumidores tem os seus próprios offsets e lê o tópico inteiro de forma independente. A divisão do trabalho só acontece entre consumidores do mesmo grupo.

**15. Por que o Kafka não entrega a mesma partição para dois consumidores do mesmo grupo?**
Para garantir a ordem dentro da partição e evitar processamento duplicado. O offset do grupo é um só por partição; com dois leitores, os dois processariam as mesmas mensagens e disputariam o commit. Por isso o paralelismo máximo de um grupo é o número de partições.

**16. Os pedidos do mesmo cliente caíram sempre no mesmo consumidor? Por que isso importa?**
Sim. A key é o cliente, e a mesma key sempre vai para a mesma partição, que é lida por um único consumidor do grupo. Assim os pedidos de um cliente são processados na ordem em que foram enviados, o que evita, por exemplo, processar um cancelamento antes da compra.

**17. Por que `fromBeginning: true` não fez o consumidor reler tudo desde o offset 0?**
Porque `fromBeginning` só vale quando o grupo ainda não tem offset salvo. Depois que o grupo faz commit, o Kafka retoma do último offset confirmado. Para reler tudo é preciso usar um `groupId` novo ou resetar os offsets do grupo.
