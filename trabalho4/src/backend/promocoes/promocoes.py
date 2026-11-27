# MS Promoções
# • Consome interesse.promocao (e interesse.cancelado) e guarda os inscritos.
# • Gera promoções (menu no terminal) e publica promocao.gerada no RabbitMQ.
#   O MS Principal consome esse evento e entrega a promoção ao frontend em
#   tempo real por GraphQL Subscription.
#
# Trabalho 4: a integração com a API externa de e-mail (Resend) foi removida.
#
# Como rodar (a partir de src/):
#   uv run python -m backend.promocoes.promocoes

import ast
import json
import os
import sqlite3
import threading
import uuid
from datetime import datetime
from pathlib import Path

import pika

from helpers.helper import EXCHANGE_ECOMMERCE_NAME, init_ecommerce_exchange

# ---------------------------------------------------------------- Config
DB_PATH = Path(__file__).with_name("promocoes.db")
QUEUE_NAME = "promocoes"

CATEGORIAS = ["A", "B", "C"]


# ---------------------------------------------------------------- Banco
def conectar():
    return sqlite3.connect(DB_PATH)


def inicializar_banco():
    with conectar() as con:
        con.execute(
            """
            CREATE TABLE IF NOT EXISTS interesses (
                email     TEXT NOT NULL,
                categoria TEXT NOT NULL,
                PRIMARY KEY (email, categoria)
            )
            """
        )


def salvar_interesse(email, categoria):
    with conectar() as con:
        # OR IGNORE: se a pessoa se inscrever duas vezes, não duplica.
        con.execute(
            "INSERT OR IGNORE INTO interesses (email, categoria) VALUES (?, ?)",
            (email, categoria),
        )


def remover_interesse(email, categoria):
    with conectar() as con:
        if categoria == "*":
            # Cancelar "*" = sair de todas as categorias.
            con.execute("DELETE FROM interesses WHERE email = ?", (email,))
        else:
            # Converte uma inscrição antiga em "*" nas categorias que restam.
            todas = con.execute(
                "DELETE FROM interesses WHERE email = ? AND categoria = '*'",
                (email,),
            )
            if todas.rowcount:
                con.executemany(
                    "INSERT OR IGNORE INTO interesses (email, categoria) VALUES (?, ?)",
                    [(email, outra) for outra in CATEGORIAS if outra != categoria],
                )
            con.execute(
                "DELETE FROM interesses WHERE email = ? AND categoria = ?",
                (email, categoria),
            )


def buscar_interessados(categoria):
    """E-mails inscritos na categoria OU em todas ('*')."""
    with conectar() as con:
        rows = con.execute(
            "SELECT DISTINCT email FROM interesses WHERE categoria IN (?, '*')",
            (categoria,),
        ).fetchall()
    return [r[0] for r in rows]


def listar_interesses():
    with conectar() as con:
        return con.execute(
            "SELECT email, categoria FROM interesses ORDER BY email"
        ).fetchall()


# ---------------------------------------------------------------- RabbitMQ
def _parse_mensagem(body):
    conteudo = body.decode("utf-8") if isinstance(body, (bytes, bytearray)) else str(body)
    try:
        return json.loads(conteudo)
    except json.JSONDecodeError:
        # O Gateway ainda publica str(dict); isso mantém compatibilidade.
        return ast.literal_eval(conteudo)


def receber_mensagem(ch, method, properties, body):
    try:
        dados = _parse_mensagem(body)
        email = dados["email"].strip().lower()
        categoria = dados["categoria"].strip().upper()

        if method.routing_key == "interesse.promocao":
            salvar_interesse(email, categoria)
            print(f"\n[PROMOCOES] {email} inscrito na categoria {categoria}")
        elif method.routing_key == "interesse.cancelado":
            remover_interesse(email, categoria)
            print(f"\n[PROMOCOES] {email} cancelou a categoria {categoria}")
    except (KeyError, ValueError, SyntaxError, AttributeError) as erro:
        print(f"\n[PROMOCOES] Mensagem inválida descartada: {erro}")

    ch.basic_ack(delivery_tag=method.delivery_tag)


def iniciar_consumo():
    # Conexão própria: o pika não pode ser compartilhado entre threads.
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    channel = connection.channel()
    init_ecommerce_exchange(channel)

    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    for routing_key in ("interesse.promocao", "interesse.cancelado"):
        channel.queue_bind(
            exchange=EXCHANGE_ECOMMERCE_NAME,
            queue=QUEUE_NAME,
            routing_key=routing_key,
        )

    channel.basic_consume(
        queue=QUEUE_NAME,
        on_message_callback=receber_mensagem,
        auto_ack=False,
    )
    channel.start_consuming()


# ---------------------------------------------------------------- Publicação
def publicar_promocao(promocao):
    """Publica promocao.gerada no RabbitMQ (conexão curta, como no Gateway)."""
    connection = pika.BlockingConnection(pika.ConnectionParameters(host="localhost"))
    try:
        channel = connection.channel()
        init_ecommerce_exchange(channel)
        channel.basic_publish(
            exchange=EXCHANGE_ECOMMERCE_NAME,
            routing_key="promocao.gerada",
            body=json.dumps(promocao, ensure_ascii=False),
        )
    finally:
        connection.close()


def gerar_promocao(categoria, descricao, desconto):
    interessados = buscar_interessados(categoria)
    if not interessados:
        print(f"[PROMOCOES] Ninguém inscrito na categoria {categoria}; promoção publicada mesmo assim.")

    promocao = {
        "id": uuid.uuid4().hex[:8],
        "categoria": categoria,
        "descricao": descricao,
        "desconto": int(desconto),
        "criada_em": datetime.now().strftime("%H:%M:%S"),
        # Quem deve receber: o Gateway só entrega a promoção às Subscriptions
        # destes e-mails (inscritos na categoria ou em "*").
        "emails": interessados,
    }
    publicar_promocao(promocao)
    print(
        f"[PROMOCOES] promocao.gerada publicada: categoria {categoria}, "
        f"{desconto}% OFF, {len(interessados)} interessado(s)."
    )


# ---------------------------------------------------------------- Menu
def menu():
    while True:
        print("\n===== MS PROMOÇÕES =====")
        print("1 - Gerar promoção")
        print("2 - Listar inscritos")
        print("0 - Sair")
        opcao = input("> ").strip()

        if opcao == "1":
            categoria = input(f"Categoria {CATEGORIAS}: ").strip().upper()
            if categoria not in CATEGORIAS:
                print("Categoria inválida.")
                continue
            descricao = input("Descrição da promoção: ").strip() or "Ofertas imperdíveis!"
            desconto = input("Desconto (%): ").strip()
            if not desconto.isdigit():
                print("Desconto inválido.")
                continue
            gerar_promocao(categoria, descricao, desconto)

        elif opcao == "2":
            inscritos = listar_interesses()
            if not inscritos:
                print("Nenhum inscrito.")
            for email, categoria in inscritos:
                print(f"  {email:35} {categoria}")

        elif opcao == "0":
            print("Encerrando...")
            os._exit(0)


if __name__ == "__main__":
    inicializar_banco()

    # Thread 1 (fundo): escuta o RabbitMQ. Thread principal: menu.
    threading.Thread(target=iniciar_consumo, daemon=True).start()
    print("[PROMOCOES] Aguardando eventos do RabbitMQ...")
    menu()
