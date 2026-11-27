# MS Principal / API Gateway (Trabalho 4: GraphQL)
#
# Antes (Trabalho 2): vários endpoints REST + um canal SSE avulso.
# Agora: UM endpoint GraphQL, /graphql, com:
#   • Query        produtos, pedidos
#   • Mutation     criarPedido, registrarInteresse, cancelarInteresse
#   • Subscription statusPedido(pedidoId), promocoes(email)
#     (transporte: WebSocket, protocolo graphql-transport-ws)
#
# Continua igual: publica pedido.criado / interesse.* no RabbitMQ e consome os
# eventos de Estoque, Pagamento e Entrega. Novo: consome promocao.gerada.
# A lista de produtos vem do MS Estoque, também por GraphQL (este serviço é
# o cliente GraphQL do Estoque).
#
# Como rodar (a partir de src/):
#   uv run uvicorn backend.main.main:app --host 127.0.0.1 --port 8000
# Tela de testes (GraphiQL): http://127.0.0.1:8000/graphql

import asyncio
import json
import os
import threading
from contextlib import asynccontextmanager
from typing import AsyncGenerator, Optional

import httpx
import pika
import strawberry
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from strawberry.fastapi import GraphQLRouter
from strawberry.subscriptions import GRAPHQL_TRANSPORT_WS_PROTOCOL

from backend.main.consumer import iniciar_consumo
from backend.main.db import (
    buscar_pedido,
    criar_pedido as salvar_pedido,
    inicializar_banco,
    listar_pedidos as buscar_pedidos,
)
from helpers.helper import EXCHANGE_ECOMMERCE_NAME, init_ecommerce_exchange

inicializar_banco()

ESTOQUE_GRAPHQL_URL = os.getenv("ESTOQUE_GRAPHQL_URL", "http://127.0.0.1:8001/graphql")
CATEGORIAS_VALIDAS = {"A", "B", "C", "*"}

# Estado em memória usado pelas Subscriptions
loop = None
ouvintes_pedidos = {}     # id do pedido -> conjunto de filas (uma por Subscription aberta)
ouvintes_promocoes = set()  # conjunto de (email, fila)
checkout_urls = {}        # id do pedido -> URL do checkout no Mock


# =============================================================
# RabbitMQ
# =============================================================
def publicar(routing_key, corpo):
    """Abre uma conexão curta, publica no exchange ecommerce e fecha."""
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    try:
        channel = connection.channel()
        init_ecommerce_exchange(channel)
        channel.basic_publish(
            exchange=EXCHANGE_ECOMMERCE_NAME,
            routing_key=routing_key,
            body=json.dumps(corpo, ensure_ascii=False),
        )
    finally:
        connection.close()


# =============================================================
# Ponte: thread do RabbitMQ  ->  Subscriptions (event loop)
# O consumidor roda numa thread separada; call_soon_threadsafe é o jeito
# seguro de entregar dados às filas asyncio das Subscriptions.
# =============================================================
def notificar_pedido(pedido_id, atualizacao):
    def enviar():
        if atualizacao.get("url"):
            checkout_urls[pedido_id] = atualizacao["url"]
        for fila in ouvintes_pedidos.get(pedido_id, set()):
            fila.put_nowait(atualizacao)

    loop.call_soon_threadsafe(enviar)


def notificar_promocao(promocao):
    destinatarios = {e.lower() for e in promocao.get("emails", [])}

    def enviar():
        for email, fila in list(ouvintes_promocoes):
            # Filtro: só recebe quem está inscrito na categoria da promoção.
            if email in destinatarios:
                fila.put_nowait(promocao)

    loop.call_soon_threadsafe(enviar)


# =============================================================
# Tipos GraphQL (o "formato" de cada dado, com tipos fixos)
# =============================================================
@strawberry.type
class Produto:
    id: int
    nome: str
    categoria: str
    estoque: int


@strawberry.type
class ItemPedido:
    id: int
    nome: str
    categoria: str
    quantidade: int


@strawberry.input
class ItemPedidoInput:
    id: int
    nome: str
    categoria: str
    quantidade: int


@strawberry.type
class Pedido:
    id: int
    itens: list[ItemPedido]
    estoque: str
    pagamento: str
    envio: str
    url_pagamento: Optional[str] = None


@strawberry.type
class Resultado:
    sucesso: bool
    mensagem: str


@strawberry.type
class AtualizacaoPedido:
    pedido_id: int
    campo: Optional[str] = None   # "estoque" | "pagamento" | "envio"
    status: Optional[str] = None  # ex.: "ok", "aprovado", "enviado"
    url: Optional[str] = None     # URL do checkout, quando o Pagamento a cria


@strawberry.type
class Promocao:
    id: str
    categoria: str
    descricao: str
    desconto: int
    criada_em: str


def pedido_do_banco(dados):
    return Pedido(
        id=dados["id"],
        itens=[ItemPedido(**item) for item in dados["produtos"]],
        estoque=dados["estoque"],
        pagamento=dados["pagamento"],
        envio=dados["envio"],
        url_pagamento=checkout_urls.get(dados["id"]),
    )


def validar_interesse(email, categoria):
    email = email.strip().lower()
    categoria = categoria.strip().upper()
    if "@" not in email:
        raise ValueError("E-mail inválido.")
    if categoria not in CATEGORIAS_VALIDAS:
        raise ValueError("Categoria deve ser A, B, C ou *.")
    return email, categoria


# =============================================================
# Query: leituras
# =============================================================
CONSULTA_PRODUTOS_ESTOQUE = "query { produtos { id nome categoria estoque } }"


@strawberry.type
class Query:
    @strawberry.field(description="Produtos disponíveis, consultados no MS Estoque via GraphQL.")
    async def produtos(self) -> list[Produto]:
        try:
            async with httpx.AsyncClient(timeout=5.0) as cliente:
                resposta = await cliente.post(
                    ESTOQUE_GRAPHQL_URL, json={"query": CONSULTA_PRODUTOS_ESTOQUE}
                )
                resposta.raise_for_status()
                corpo = resposta.json()
        except httpx.HTTPError as erro:
            raise Exception("Não foi possível consultar o MS Estoque.") from erro

        if corpo.get("errors"):
            raise Exception(f"Erro no MS Estoque: {corpo['errors'][0]['message']}")
        return [Produto(**p) for p in corpo["data"]["produtos"]]

    @strawberry.field(description="Histórico de pedidos salvos no Gateway.")
    def pedidos(self) -> list[Pedido]:
        return [pedido_do_banco(p) for p in buscar_pedidos()]


# =============================================================
# Mutation: ações que mudam algo
# =============================================================
@strawberry.type
class Mutation:
    @strawberry.mutation(description="Cria um pedido e publica pedido.criado.")
    def criar_pedido(self, itens: list[ItemPedidoInput]) -> Pedido:
        if not itens:
            raise ValueError("O pedido precisa de pelo menos um item.")
        novo = {"produtos": [strawberry.asdict(item) for item in itens]}
        novo["id"] = salvar_pedido(novo)
        publicar("pedido.criado", novo)
        return pedido_do_banco(buscar_pedido(novo["id"]))

    @strawberry.mutation(description="Registra interesse em promoções de uma categoria.")
    def registrar_interesse(self, email: str, categoria: str) -> Resultado:
        email, categoria = validar_interesse(email, categoria)
        publicar("interesse.promocao", {"email": email, "categoria": categoria})
        return Resultado(sucesso=True, mensagem=f"{email} inscrito na categoria {categoria}.")

    @strawberry.mutation(description="Cancela o interesse em promoções de uma categoria.")
    def cancelar_interesse(self, email: str, categoria: str) -> Resultado:
        email, categoria = validar_interesse(email, categoria)
        publicar("interesse.cancelado", {"email": email, "categoria": categoria})
        return Resultado(sucesso=True, mensagem=f"{email} saiu da categoria {categoria}.")


# =============================================================
# Subscription: tempo real
# =============================================================
@strawberry.type
class Subscription:
    @strawberry.subscription(description="Cada mudança de estado de um pedido.")
    async def status_pedido(self, pedido_id: int) -> AsyncGenerator[AtualizacaoPedido, None]:
        fila = asyncio.Queue()
        ouvintes_pedidos.setdefault(pedido_id, set()).add(fila)
        try:
            # Primeiro, o que já aconteceu antes do frontend se inscrever.
            pedido = buscar_pedido(pedido_id)
            if pedido:
                for campo in ("estoque", "pagamento", "envio"):
                    if pedido[campo] != "pendente":
                        yield AtualizacaoPedido(pedido_id=pedido_id, campo=campo, status=pedido[campo])
            if checkout_urls.get(pedido_id):
                yield AtualizacaoPedido(pedido_id=pedido_id, url=checkout_urls[pedido_id])

            # Depois, cada novidade que chegar do RabbitMQ.
            while True:
                atualizacao = await fila.get()
                yield AtualizacaoPedido(
                    pedido_id=pedido_id,
                    campo=atualizacao.get("campo"),
                    status=atualizacao.get("status"),
                    url=atualizacao.get("url"),
                )
        finally:
            filas = ouvintes_pedidos.get(pedido_id, set())
            filas.discard(fila)
            if not filas:
                ouvintes_pedidos.pop(pedido_id, None)

    @strawberry.subscription(description="Promoções novas das categorias em que este e-mail está inscrito.")
    async def promocoes(self, email: str) -> AsyncGenerator[Promocao, None]:
        fila = asyncio.Queue()
        inscricao = (email.strip().lower(), fila)
        ouvintes_promocoes.add(inscricao)
        try:
            while True:
                p = await fila.get()
                yield Promocao(
                    id=p["id"],
                    categoria=p["categoria"],
                    descricao=p["descricao"],
                    desconto=p["desconto"],
                    criada_em=p["criada_em"],
                )
        finally:
            ouvintes_promocoes.discard(inscricao)


schema = strawberry.Schema(query=Query, mutation=Mutation, subscription=Subscription)


# =============================================================
# Aplicação
# =============================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    global loop
    loop = asyncio.get_running_loop()
    threading.Thread(
        target=iniciar_consumo,
        args=(notificar_pedido, notificar_promocao),
        daemon=True,
    ).start()
    yield


app = FastAPI(lifespan=lifespan, title="API Gateway (GraphQL)", openapi_url=None)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
# O único endpoint: /graphql (HTTP para Query/Mutation, WebSocket para Subscription).
# allowed_origins: o Strawberry recusa WebSocket de outra origem por segurança;
# liberamos as origens locais do frontend e do GraphiQL.
ORIGENS_GRAPHQL = [
    "http://127.0.0.1:8080",
    "http://localhost:8080",
    "http://127.0.0.1:8000",
    "http://localhost:8000",
]
app.include_router(
    GraphQLRouter(
        schema,
        allowed_origins=ORIGENS_GRAPHQL,
        subscription_protocols=[GRAPHQL_TRANSPORT_WS_PROTOCOL],
    ),
    prefix="/graphql",
)
