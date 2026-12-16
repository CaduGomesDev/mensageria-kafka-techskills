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

## Para refletir

**04. As mensagens enviadas com o consumidor desligado foram perdidas?**
Não. O Kafka guarda as mensagens no tópico e o grupo `mensagens-group` tem o seu offset salvo. Ao religar, o consumidor continua de onde parou e lê tudo o que chegou enquanto estava fora.

**08. Quanto tempo para 100 e-mails com um único worker? Como reduzir?**
Cerca de 200 segundos (100 × 2 s), pois o worker processa um por vez. Para reduzir: criar o tópico com mais partições e subir vários workers no mesmo grupo, ou processar vários e-mails em paralelo dentro do worker (`partitionsConsumedConcurrently` ou `eachBatch` com `Promise.all`).
