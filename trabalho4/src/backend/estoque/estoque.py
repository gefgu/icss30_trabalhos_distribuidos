# Consome pedido.criado e pedido.excluido.
# • Verifica a disponibilidade dos produtos, realiza a reserva/baixa e
# publica pedido.estoque_ok ou estoque.indisponivel.
# • (0,1) Persiste os dados dos produtos em estoque.
# • (0,1) Expõe um endpoint para o MS Gateway consultar produtos
# disponíveis.
#
# Trabalho 4: a consulta de produtos deixou de ser REST e passou a ser uma
# Query GraphQL em http://127.0.0.1:8001/graphql (o Gateway é o cliente).


# O Microsserviço Estoque é responsável pelo gerenciamento do estoque dos produtos.
# O serviço deverá consumir os eventos:
# • pedido.criado;
# • pedido.excluido.
# Ao receber um evento pedido.criado, o microsserviço Estoque deverá verificar a
# disponibilidade dos produtos solicitados.
# Caso todos os produtos estejam disponíveis, o serviço deverá realizar a respectiva
# reserva/baixa no estoque e publicar um evento utilizando a routing
# key pedido.estoque_ok, indicando que o pedido está apto a prosseguir para o
# processamento do pagamento.
# Caso algum produto não esteja disponível, o microsserviço Estoque deverá publicar um
# evento utilizando a routing key estoque.indisponivel, informando o pedido que não
# pode ser atendido.
# Ao receber um evento pedido.excluido, o microsserviço Estoque deverá devolver ao
# estoque os produtos que haviam sido reservados para o pedido.

import ast
import json
import threading
from pathlib import Path
import uvicorn
import strawberry
from fastapi import FastAPI
from strawberry.fastapi import GraphQLRouter
import pika

from helpers.helper import (
    EXCHANGE_ECOMMERCE_NAME,
    init_ecommerce_exchange,
)


ARQUIVO_PRODUTOS = Path(__file__).with_name("produtos.json")
ARQUIVO_RESERVAS = Path(__file__).with_name("reservas.json")

def _carregar_produtos():
    with ARQUIVO_PRODUTOS.open("r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)

    if not isinstance(dados, list):
        raise ValueError("produtos.json deve conter uma lista de produtos.")
    return dados


def _salvar_produtos():
    arquivo_temporario = ARQUIVO_PRODUTOS.with_suffix(".json.tmp")
    arquivo_temporario.write_text(
        json.dumps(produtos, ensure_ascii=False, indent=4) + "\n",
        encoding="utf-8",
    )
    arquivo_temporario.replace(ARQUIVO_PRODUTOS)


def _carregar_reservas():
    if not ARQUIVO_RESERVAS.exists():
        return {}

    with ARQUIVO_RESERVAS.open("r", encoding="utf-8") as arquivo:
        dados = json.load(arquivo)

    if not isinstance(dados, dict):
        raise ValueError("reservas.json deve conter um objeto de reservas.")
    return {int(pedido_id): itens for pedido_id, itens in dados.items()}


def _salvar_reservas():
    arquivo_temporario = ARQUIVO_RESERVAS.with_suffix(".json.tmp")
    arquivo_temporario.write_text(
        json.dumps(reservas, ensure_ascii=False, indent=4) + "\n",
        encoding="utf-8",
    )
    arquivo_temporario.replace(ARQUIVO_RESERVAS)


produtos = _carregar_produtos()
reservas = _carregar_reservas()


def _parse_mensagem(body):
    if isinstance(body, (bytes, bytearray)):
        conteudo = body.decode("utf-8")
    else:
        conteudo = str(body)

    conteudo = conteudo.strip()
    if not conteudo or conteudo in {"None", "null"}:
        return {}

    try:
        return json.loads(conteudo)
    except json.JSONDecodeError:
        try:
            return ast.literal_eval(conteudo)
        except (ValueError, SyntaxError):
            return {"id": conteudo}


def _obter_id_pedido(dados):
    if isinstance(dados, dict):
        pedido_id = dados.get("id")
    else:
        pedido_id = dados

    if isinstance(pedido_id, str):
        pedido_id = pedido_id.strip()
        if pedido_id.isdigit():
            return int(pedido_id)
        try:
            return int(ast.literal_eval(pedido_id))
        except (ValueError, SyntaxError):
            return pedido_id

    return pedido_id


def processar_pedido(pedido):
    dados = pedido if isinstance(pedido, dict) else _parse_mensagem(pedido)
    pedido_id = _obter_id_pedido(dados)
    itens = dados.get("produtos", []) if isinstance(dados, dict) else []

    # Uma mensagem RabbitMQ pode ser entregue novamente; não reserve duas vezes.
    if pedido_id in reservas:
        return {
            "id": pedido_id,
            "status": "estoque_ok",
            "mensagem": "Pedido já reservado anteriormente.",
        }

    if not itens:
        return {
            "id": pedido_id,
            "status": "indisponivel",
            "mensagem": "Pedido sem produtos.",
        }

    quantidades_por_produto = {}
    for item in itens:
        produto_id = item.get("id") if isinstance(item, dict) else item
        quantidade = item.get("quantidade", 1) if isinstance(item, dict) else 1

        if (
            not isinstance(quantidade, int)
            or isinstance(quantidade, bool)
            or quantidade < 1
        ):
            return {
                "id": pedido_id,
                "status": "indisponivel",
                "mensagem": f"Quantidade inválida para o produto {produto_id}.",
            }

        quantidades_por_produto[produto_id] = (
            quantidades_por_produto.get(produto_id, 0) + quantidade
        )

    itens_para_reservar = []
    for produto_id, quantidade in quantidades_por_produto.items():
        produto = next((p for p in produtos if p["id"] == produto_id), None)
        if produto is None:
            return {
                "id": pedido_id,
                "status": "indisponivel",
                "mensagem": f"Produto {produto_id} não encontrado.",
            }

        if produto["estoque"] < quantidade:
            return {
                "id": pedido_id,
                "status": "indisponivel",
                "mensagem": f"Produto {produto_id} sem estoque suficiente.",
            }

        itens_para_reservar.append({"id": produto_id, "quantidade": quantidade})

    for item in itens_para_reservar:
        produto = next((p for p in produtos if p["id"] == item["id"]), None)
        if produto is not None:
            produto["estoque"] -= item["quantidade"]

    reservas[pedido_id] = itens_para_reservar
    _salvar_produtos()
    _salvar_reservas()
    return {
        "id": pedido_id,
        "status": "estoque_ok",
        "mensagem": "Produto(s) reservados com sucesso.",
    }


def processar_exclusao(pedido_id):
    id_pedido = _obter_id_pedido(pedido_id)
    itens_reservados = reservas.pop(id_pedido, [])

    for item in itens_reservados:
        produto = next((p for p in produtos if p["id"] == item["id"]), None)
        if produto is not None:
            produto["estoque"] += item["quantidade"]

    if itens_reservados:
        _salvar_produtos()
        _salvar_reservas()

    return {
        "id": id_pedido,
        "status": "pedido_cancelado",
        "mensagem": "Produtos devolvidos ao estoque.",
    }


def receber_mensagem(ch, method, properties, body):
    mensagem = _parse_mensagem(body)
    routing_key = method.routing_key

    if routing_key == "pedido.criado":
        # verify signature from producer (main) using its public key
        resultado = processar_pedido(mensagem)
        pedido_id = resultado["id"]

        # publish as plain string and put signature in header
        payload = {"id": pedido_id}
        body_out = str(payload)

        if resultado["status"] == "estoque_ok":
            ch.basic_publish(
                exchange=EXCHANGE_ECOMMERCE_NAME,
                routing_key="pedido.estoque_ok",
                body=body_out,
            )
            print(f"[ESTOQUE] Pedido {pedido_id} passou pela validação do estoque.")
        else:
            ch.basic_publish(
                exchange=EXCHANGE_ECOMMERCE_NAME,
                routing_key="estoque.indisponivel",
                body=body_out,
            )
            print(f"[ESTOQUE] Pedido {pedido_id} indisponível: {resultado['mensagem']}")

    elif routing_key == "pedido.excluido":
        pedido_id = _obter_id_pedido(mensagem)
        resultado = processar_exclusao(pedido_id)
        print(f"[ESTOQUE] Pedido {resultado['id']} cancelado e devolvido ao estoque.")

    ch.basic_ack(delivery_tag=method.delivery_tag)

# ---------------------------------------------------------------- GraphQL
# O "formato" de um produto no GraphQL. Cada campo tem um tipo fixo.
@strawberry.type
class Produto:
    id: int
    nome: str
    categoria: str
    estoque: int


@strawberry.type
class Query:
    @strawberry.field(description="Produtos com estoque maior que zero.")
    def produtos(self) -> list[Produto]:
        return [
            Produto(
                id=p["id"],
                nome=p["nome"],
                categoria=p["categoria"],
                estoque=p["estoque"],
            )
            for p in produtos
            if p["estoque"] > 0
        ]


schema = strawberry.Schema(query=Query)

app = FastAPI(title="MS Estoque")
# Um único endpoint: POST /graphql (e a tela de testes GraphiQL no navegador).
app.include_router(GraphQLRouter(schema), prefix="/graphql")

if __name__ == "__main__":
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    channel = connection.channel()

    init_ecommerce_exchange(channel)

    queue_name = "estoque"
    channel.queue_declare(queue=queue_name, durable=True)

    channel.queue_bind(
        exchange=EXCHANGE_ECOMMERCE_NAME,
        queue=queue_name,
        routing_key="pedido.criado",
    )

    channel.queue_bind(
        exchange=EXCHANGE_ECOMMERCE_NAME,
        queue=queue_name,
        routing_key="pedido.excluido",
    )

    threading.Thread(
        target=lambda: uvicorn.run(app, host="127.0.0.1", port=8001),
        daemon=True,
    ).start()

    channel.basic_consume(
        queue=queue_name,
        on_message_callback=receber_mensagem,
        auto_ack=False,
    )

    print("[ESTOQUE] Aguardando eventos do RabbitMQ...")
    channel.start_consuming()
