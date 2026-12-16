# Mensageria na Prática: Kafka + TypeScript

Sistema de pedidos assíncrono com Kafka, construído exercício a exercício (um commit por exercício).

## Como rodar

Requisitos: Node.js 20+ e Docker.

```bash
npm install
cp .env.example .env
docker compose up -d
```

Use um terminal para cada produtor ou consumidor.

Variáveis opcionais, passadas na linha de comando: `NOME_CONSUMIDOR` (identifica o consumidor nos logs), `GROUP_ID` (grupo do consumidor de pedidos), `TOPICO_PEDIDOS` (tópico do produtor e do consumidor de pedidos, padrão `pedidos`), `TAXA_FALHA`, `ESPERA_RETRY_MS` e `LOG_PRETTY=true` (logs legíveis com pino-pretty; o padrão é JSON).

```bash
NOME_CONSUMIDOR=consumidor-B npm run dev:pedido-consumer
```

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
