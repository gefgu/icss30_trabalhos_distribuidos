# Trabalho 4: Sistemas Distribuídos (GraphQL)

Evolução do e-commerce do Trabalho 2. A comunicação síncrona e em tempo real passou a ser **GraphQL**:

- Frontend ↔ API Gateway: um único endpoint **`/graphql`** com Queries, Mutations e **Subscriptions** (WebSocket, protocolo `graphql-transport-ws`). Os endpoints REST e o SSE avulso foram removidos.
- API Gateway ↔ MS Estoque: Query GraphQL (o Gateway é o cliente GraphQL do Estoque).
- MS Promoções: sem e-mail (Resend removido). Publica `promocao.gerada` no RabbitMQ; o Gateway consome e entrega pela Subscription `promocoes`.

Continuam iguais: RabbitMQ como broker e REST/Webhook com o Mock de Pagamento.

## Onde está cada requisito

| Requisito | Onde |
| --- | --- |
| Endpoint único `/graphql` | `src/backend/main/main.py` (fim do arquivo) |
| Query de produtos | `main.py`, `Query.produtos` |
| Mutations: criar pedido, registrar e cancelar interesse | `main.py`, classe `Mutation` |
| Subscription de pedidos | `main.py`, `Subscription.status_pedido` |
| Subscription de promoções, filtrada por categoria | `main.py`, `Subscription.promocoes` e `notificar_promocao` |
| Estoque expõe Query GraphQL | `src/backend/estoque/estoque.py`, classe `Query` |
| Gateway como cliente GraphQL do Estoque | `main.py`, `Query.produtos` (POST em `http://127.0.0.1:8001/graphql`) |
| Promoções publica `promocao.gerada` | `src/backend/promocoes/promocoes.py`, `gerar_promocao` |
| Gateway consome `promocao.gerada` | `src/backend/main/consumer.py` |
| Cliente GraphQL do frontend (fetch + WebSocket) | `src/frontend/app.js`, seção 0 |

## Esquema GraphQL do Gateway

```graphql
type Query {
  produtos: [Produto!]!
  pedidos: [Pedido!]!
}

type Mutation {
  criarPedido(itens: [ItemPedidoInput!]!): Pedido!
  registrarInteresse(email: String!, categoria: String!): Resultado!
  cancelarInteresse(email: String!, categoria: String!): Resultado!
}

type Subscription {
  statusPedido(pedidoId: Int!): AtualizacaoPedido!
  promocoes(email: String!): Promocao!
}
```

O esquema completo e uma tela para testar tudo (GraphiQL) ficam em <http://127.0.0.1:8000/graphql>.

## Fluxo das promoções

1. Frontend: `mutation registrarInteresse(email, categoria)` e abre `subscription promocoes(email)`.
2. Gateway publica `interesse.promocao`; o MS Promoções guarda o e-mail e a categoria no SQLite.
3. No menu do MS Promoções (opção 1), uma promoção é gerada e publicada como `promocao.gerada`, com a lista de e-mails inscritos na categoria (ou em `*`).
4. O Gateway consome o evento e entrega a promoção **só** às Subscriptions desses e-mails.

O cancelamento de uma categoria vale também para quem se inscreveu em `*`, preservando as demais categorias. Cancelar `*` remove todos os interesses daquele e-mail.

## Instalação

Na pasta `trabalho4`:

```bash
uv venv
uv pip install --python .venv/bin/python -r requirements.txt
```

## Execução

Com o RabbitMQ rodando:

```bash
./start_services_tmux.sh
```

Ou manualmente, um terminal por comando, todos dentro de `src`:

```bash
uv run uvicorn backend.main.main:app --host 127.0.0.1 --port 8000
uv run python -m backend.estoque.estoque
uv run python -m backend.pagamento.pagamento
uv run python -m backend.entrega.entrega
uv run python -m backend.promocoes.promocoes
uv run python -m mock_pagamento.app_pagamento
uv run python -m http.server 8080 --bind 127.0.0.1 --directory frontend
```

Abra <http://127.0.0.1:8080>.

| Serviço | Endereço |
| --- | --- |
| Frontend | <http://127.0.0.1:8080> |
| Gateway (GraphQL) | <http://127.0.0.1:8000/graphql> |
| Estoque (GraphQL) | <http://127.0.0.1:8001/graphql> |
| Pagamento (webhook REST) | <http://127.0.0.1:8002/webhook/pagamento> |
| Mock de Pagamento | <http://127.0.0.1:8003> |

## Observações

- O Gateway aceita WebSocket do frontend local na porta 8080 e do GraphiQL local na porta 8000, tanto com `127.0.0.1` quanto com `localhost`.
- As mensagens RabbitMQ não têm assinatura digital.
- O Mock mantém os pagamentos em memória.
