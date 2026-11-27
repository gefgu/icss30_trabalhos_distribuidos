import ast
import json

EXCHANGE_ECOMMERCE_NAME = 'ecommerce'
EXCHANGE_PROMOCOES_NAME = 'promocoes'

def init_promocoes_exchange(channel):
    """
    Inicializa o exchange de promoções no RabbitMQ.
    """
    channel.exchange_declare(exchange='promocoes', exchange_type='topic')

def init_ecommerce_exchange(channel):
    """
    Inicializa o exchange de e-commerce no RabbitMQ.
    """
    channel.exchange_declare(exchange='ecommerce', exchange_type='direct')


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
