// =============================================================
// Frontend da Loja Distribuída (Trabalho 4)
// Fala com o API Gateway SÓ por GraphQL, num único endpoint /graphql:
//   • Query e Mutation  -> HTTP POST (fetch)
//   • Subscription      -> WebSocket, protocolo graphql-transport-ws
// =============================================================

const GRAPHQL_HTTP = "http://127.0.0.1:8000/graphql";
const GRAPHQL_WS = "ws://127.0.0.1:8000/graphql";

// =============================================================
// 0. CLIENTE GRAPHQL
// =============================================================

// Query ou Mutation: um POST com {query, variables}. A resposta vem
// como {data: ...} ou {errors: [...]}.
async function graphql(query, variables = {}) {
  const resposta = await fetch(GRAPHQL_HTTP, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ query, variables }),
  });
  const corpo = await resposta.json();
  if (corpo.errors && corpo.errors.length) throw new Error(corpo.errors[0].message);
  return corpo.data;
}

// Subscription: uma única conexão WebSocket, com várias assinaturas dentro.
// Protocolo graphql-transport-ws (mensagens JSON com um campo "type"):
//   cliente -> connection_init        servidor -> connection_ack
//   cliente -> subscribe {id, query}  servidor -> next {id, payload} (várias vezes)
//   cliente -> complete {id}          (para cancelar uma assinatura)
let socket = null;
let socketPronto = false;
let proximoId = 1;
const assinaturas = new Map(); // id -> {mensagem, aoReceber}

function abrirSocket() {
  socket = new WebSocket(GRAPHQL_WS, "graphql-transport-ws");
  socketPronto = false;

  socket.onopen = () => socket.send(JSON.stringify({ type: "connection_init" }));

  socket.onmessage = (evento) => {
    const msg = JSON.parse(evento.data);
    if (msg.type === "connection_ack") {
      socketPronto = true;
      // Envia (ou reenvia, após reconectar) todas as assinaturas ativas.
      for (const { mensagem } of assinaturas.values()) socket.send(JSON.stringify(mensagem));
    } else if (msg.type === "next") {
      assinaturas.get(msg.id)?.aoReceber(msg.payload.data);
    } else if (msg.type === "error") {
      console.error("Erro na subscription", msg.id, msg.payload);
    } else if (msg.type === "ping") {
      socket.send(JSON.stringify({ type: "pong" }));
    }
  };

  socket.onclose = () => {
    socketPronto = false;
    console.warn("WebSocket fechado; reconectando em 2 s...");
    setTimeout(abrirSocket, 2000);
  };
}

function assinar(query, variables, aoReceber) {
  const id = String(proximoId++);
  const mensagem = { id, type: "subscribe", payload: { query, variables } };
  assinaturas.set(id, { mensagem, aoReceber });

  if (!socket) abrirSocket();
  else if (socketPronto) socket.send(JSON.stringify(mensagem));

  // Devolve um objeto com close(), para cancelar a assinatura.
  return {
    close() {
      assinaturas.delete(id);
      if (socketPronto) socket.send(JSON.stringify({ id, type: "complete" }));
    },
  };
}

// ---------------------------------------------------------------- Estado
let produtos = [];           // catálogo carregado
const carrinho = new Map();  // id do produto -> quantidade
const pedidos = new Map();   // id do pedido  -> dados do pedido

// ---------------------------------------------------------------- Atalhos
const $ = (id) => document.getElementById(id);

// Evita que um texto vindo da API seja interpretado como HTML.
function escapar(texto) {
  const div = document.createElement("div");
  div.textContent = String(texto);
  return div.innerHTML;
}

function mostrarMensagem(elemento, texto, tipo) {
  elemento.textContent = texto;
  elemento.className = `mensagem ${tipo}`;
}

// =============================================================
// 1. CATÁLOGO  (Query produtos)
// =============================================================
async function carregarProdutos() {
  const aviso = $("aviso-catalogo");
  aviso.hidden = true;

  try {
    const dados = await graphql(`
      query {
        produtos { id nome categoria estoque }
      }
    `);
    produtos = dados.produtos;
    if (produtos.length === 0) {
      mostrarAvisoCatalogo("Não há produtos disponíveis em estoque.");
    }
  } catch (erro) {
    mostrarAvisoCatalogo(`Não foi possível consultar os produtos: ${erro.message}`);
    return false;
  }
  renderizarProdutos();
  renderizarCarrinho();
  return true;
}

function mostrarAvisoCatalogo(texto) {
  const aviso = $("aviso-catalogo");
  aviso.textContent = texto;
  aviso.hidden = false;
}

function renderizarProdutos() {
  $("lista-produtos").innerHTML = produtos
    .map((p) => {
      const noCarrinho = carrinho.get(p.id) || 0;
      const semEstoque = p.estoque - noCarrinho <= 0;
      return `
        <li class="produto">
          <span class="selo" aria-hidden="true">${escapar(p.categoria)}</span>
          <div>
            <div class="produto-nome">${escapar(p.nome)}</div>
            <div class="produto-estoque ${p.estoque === 0 ? "zerado" : ""}">
              ${p.estoque === 0 ? "Sem estoque" : `${p.estoque} em estoque`} · categoria ${escapar(p.categoria)}
            </div>
          </div>
          <button class="botao secundario" data-adicionar="${p.id}" ${semEstoque ? "disabled" : ""}>
            Adicionar
          </button>
        </li>`;
    })
    .join("");
}

// Um único "ouvinte" na lista inteira, em vez de um por botão.
$("lista-produtos").addEventListener("click", (evento) => {
  const botao = evento.target.closest("[data-adicionar]");
  if (!botao) return;
  adicionarAoCarrinho(Number(botao.dataset.adicionar));
});

// =============================================================
// 2. CARRINHO E CRIAÇÃO DO PEDIDO  (Mutation criarPedido)
// =============================================================
function adicionarAoCarrinho(idProduto) {
  carrinho.set(idProduto, (carrinho.get(idProduto) || 0) + 1);
  renderizarCarrinho();
  renderizarProdutos();
}

function removerDoCarrinho(idProduto) {
  carrinho.delete(idProduto);
  renderizarCarrinho();
  renderizarProdutos();
}

function renderizarCarrinho() {
  const itens = [...carrinho.entries()];
  $("itens-carrinho").innerHTML = itens
    .map(([id, quantidade]) => {
      const produto = produtos.find((p) => p.id === id);
      return `
        <li class="item">
          <span>${quantidade}× ${escapar(produto?.nome ?? `Produto #${id}`)}</span>
          <button data-remover="${id}">remover</button>
        </li>`;
    })
    .join("");

  $("carrinho-vazio").hidden = itens.length > 0;
  $("botao-finalizar").disabled = itens.length === 0 || itens.some(([id, quantidade]) => {
    const produto = produtos.find((p) => p.id === id);
    return !produto || produto.estoque < quantidade;
  });
}

$("itens-carrinho").addEventListener("click", (evento) => {
  const botao = evento.target.closest("[data-remover]");
  if (botao) removerDoCarrinho(Number(botao.dataset.remover));
});

$("botao-finalizar").addEventListener("click", finalizarPedido);

async function finalizarPedido() {
  const mensagem = $("msg-carrinho");
  const botao = $("botao-finalizar");
  const abaCheckout = window.open("about:blank", "_blank");
  if (abaCheckout) {
    abaCheckout.document.write("<title>Checkout</title><p>Aguardando confirmação do estoque e criação do pagamento...</p>");
    abaCheckout.document.close();
  }

  // Monta o corpo no formato que o Gateway espera (modelo Pedido).
  const itens = [...carrinho.entries()].map(([id, quantidade]) => {
    const p = produtos.find((produto) => produto.id === id);
    return { id: p.id, nome: p.nome, categoria: p.categoria, quantidade };
  });

  botao.disabled = true;
  try {
    const resposta = await graphql(
      `mutation CriarPedido($itens: [ItemPedidoInput!]!) {
        criarPedido(itens: $itens) { id }
      }`,
      { itens },
    );
    const dados = resposta.criarPedido;

    // Guarda o pedido e já começa a escutar o status dele.
    pedidos.set(dados.id, {
      id: dados.id,
      itens,
      estoque: "pendente",
      pagamento: "pendente",
      envio: "pendente",
      urlPagamento: null,
      abaCheckout,
      conexao: null,
    });
    acompanharPedido(dados.id);

    carrinho.clear();
    renderizarCarrinho();
    renderizarProdutos();
    renderizarPedidos();
    mostrarMensagem(mensagem, `Pedido #${dados.id} criado. Acompanhe abaixo.`, "ok");
  } catch (erro) {
    if (abaCheckout && !abaCheckout.closed) abaCheckout.close();
    botao.disabled = false;
    mostrarMensagem(mensagem, `Não foi possível criar o pedido: ${erro.message}.`, "erro");
  }
}

// =============================================================
// 3. ACOMPANHAMENTO EM TEMPO REAL  (Subscription statusPedido)
// =============================================================
function acompanharPedido(idPedido) {
  // O Gateway empurra cada mudança: {campo: "estoque", status: "ok"} ou {url: "..."}
  pedidos.get(idPedido).conexao = assinar(
    `subscription StatusPedido($pedidoId: Int!) {
      statusPedido(pedidoId: $pedidoId) { pedidoId campo status url }
    }`,
    { pedidoId: idPedido },
    (dados) => atualizarPedido(idPedido, dados.statusPedido),
  );
}

function atualizarPedido(idPedido, atualizacao) {
  const pedido = pedidos.get(idPedido);
  if (!pedido) return;

  // campo = "estoque" | "pagamento" | "envio"
  if (atualizacao.campo) pedido[atualizacao.campo] = atualizacao.status;

  if (atualizacao.url) {
    pedido.urlPagamento = atualizacao.url;
    if (pedido.abaCheckout && !pedido.abaCheckout.closed) {
      pedido.abaCheckout.location.href = atualizacao.url;
      pedido.abaCheckout = null;
    }
  }

  if (
    atualizacao.campo === "estoque" &&
    atualizacao.status === "indisponível" &&
    pedido.abaCheckout &&
    !pedido.abaCheckout.closed
  ) {
    pedido.abaCheckout.close();
    pedido.abaCheckout = null;
  }

  // Quando o pedido termina (bem ou mal), cancela a Subscription.
  if (pedidoTerminou(pedido) && pedido.conexao) {
    pedido.conexao.close();
    pedido.conexao = null;
  }

  renderizarPedidos();
}

function pedidoTerminou(pedido) {
  return (
    pedido.estoque === "indisponível" ||
    (pedido.estoque === "ok" &&
      (pedido.pagamento === "recusado" ||
        (pedido.pagamento === "aprovado" && pedido.envio === "enviado")))
  );
}

// Traduz o estado de cada etapa para texto + cor da bolinha.
function descreverEtapas(pedido) {
  const etapas = [];

  // Etapa 1: Estoque
  if (pedido.estoque === "ok") etapas.push(["Estoque", "Confirmado", "ok"]);
  else if (pedido.estoque === "indisponível") etapas.push(["Estoque", "Indisponível", "erro"]);
  else etapas.push(["Estoque", "Verificando", "andamento"]);

  // Etapa 2: Pagamento
  if (pedido.estoque === "indisponível") etapas.push(["Pagamento", "Cancelado", ""]);
  else if (pedido.pagamento === "aprovado") etapas.push(["Pagamento", "Aprovado", "ok"]);
  else if (pedido.pagamento === "recusado") etapas.push(["Pagamento", "Recusado", "erro"]);
  else if (pedido.estoque === "ok") etapas.push(["Pagamento", "Aguardando pagamento", "andamento"]);
  else etapas.push(["Pagamento", "Na fila", ""]);

  // Etapa 3: Envio
  if (pedido.envio === "enviado") etapas.push(["Envio", "Enviado", "ok"]);
  else if (pedido.estoque === "indisponível" || pedido.pagamento === "recusado") etapas.push(["Envio", "Cancelado", ""]);
  else if (pedido.pagamento === "aprovado") etapas.push(["Envio", "Preparando", "andamento"]);
  else etapas.push(["Envio", "Na fila", ""]);

  return etapas;
}

function renderizarPedidos() {
  const lista = [...pedidos.values()].reverse(); // mais recente primeiro
  $("sem-pedidos").hidden = lista.length > 0;

  $("lista-pedidos").innerHTML = lista
    .map((pedido) => {
      const resumo = pedido.itens.map((i) => `${i.quantidade}× ${escapar(i.nome)}`).join(", ");
      const etapas = descreverEtapas(pedido)
        .map(([nome, status, classe]) => `
          <li class="etapa ${classe}">
            <span class="etapa-nome">${nome}</span>
            <span class="etapa-status">${status}</span>
          </li>`)
        .join("");

      // Botão só aparece quando o Pagamento já mandou a URL do Mock.
      const podePagar = pedido.urlPagamento && pedido.pagamento === "pendente";
      const botaoPagar = podePagar
        ? `<button class="botao principal pagar" data-pagar="${pedido.id}">Pagar pedido</button>`
        : "";
      const botaoNovoPedido = pedido.envio === "enviado"
        ? `<button class="botao secundario novo-pedido" data-novo-pedido>Fazer novo pedido</button>`
        : "";
      const botaoRefazerPedido = pedido.pagamento === "recusado" && !pedido.itensRestaurados
        ? `<button class="botao secundario refazer-pedido" data-refazer-pedido="${pedido.id}">Refazer pedido</button>`
        : "";

      return `
        <li class="pedido">
          <div class="pedido-topo">
            <span class="pedido-titulo">Pedido #${pedido.id}</span>
            <span class="pedido-itens">${resumo}</span>
          </div>
          <ol class="trilha">${etapas}</ol>
          ${botaoPagar}
          ${botaoNovoPedido}
          ${botaoRefazerPedido}
        </li>`;
    })
    .join("");
}

async function carregarHistoricoPedidos() {
  try {
    const dados = await graphql(`
      query {
        pedidos {
          id estoque pagamento envio urlPagamento
          itens { id nome categoria quantidade }
        }
      }
    `);
    for (const pedidoSalvo of dados.pedidos) {
      if (pedidos.has(pedidoSalvo.id)) continue;

      const pedido = {
        id: pedidoSalvo.id,
        itens: pedidoSalvo.itens,
        estoque: pedidoSalvo.estoque,
        pagamento: pedidoSalvo.pagamento,
        envio: pedidoSalvo.envio,
        urlPagamento: pedidoSalvo.urlPagamento,
        abaCheckout: null,
        conexao: null,
      };
      pedidos.set(pedido.id, pedido);
    }

    for (const pedido of pedidos.values()) {
      if (!pedido.conexao && !pedidoTerminou(pedido)) acompanharPedido(pedido.id);
    }
    renderizarPedidos();
  } catch (erro) {
    console.error("Não foi possível carregar o histórico de pedidos:", erro);
  }
}

// Abre o Mock de Pagamento numa nova aba.
$("lista-pedidos").addEventListener("click", async (evento) => {
  const botaoRefazer = evento.target.closest("[data-refazer-pedido]");
  if (botaoRefazer) {
    const pedido = pedidos.get(Number(botaoRefazer.dataset.refazerPedido));
    if (!pedido || pedido.itensRestaurados) return;

    pedido.itensRestaurados = true;
    if (!await carregarProdutos()) {
      pedido.itensRestaurados = false;
      return;
    }
    const estoqueSuficiente = pedido.itens.every((item) => {
      const produto = produtos.find((p) => p.id === item.id);
      return produto && produto.estoque >= item.quantidade + (carrinho.get(item.id) || 0);
    });
    if (!estoqueSuficiente) {
      pedido.itensRestaurados = false;
      mostrarMensagem($("msg-carrinho"), "Estoque insuficiente para refazer este pedido.", "erro");
      return;
    }

    for (const item of pedido.itens) {
      carrinho.set(item.id, (carrinho.get(item.id) || 0) + item.quantidade);
    }
    renderizarCarrinho();
    renderizarProdutos();
    renderizarPedidos();
    mostrarMensagem($("msg-carrinho"), `Itens do pedido #${pedido.id} foram restaurados no carrinho.`, "ok");
    return;
  }

  const botaoNovoPedido = evento.target.closest("[data-novo-pedido]");
  if (botaoNovoPedido) {
    window.location.reload();
    return;
  }

  const botao = evento.target.closest("[data-pagar]");
  if (!botao) return;
  const pedido = pedidos.get(Number(botao.dataset.pagar));
  window.open(pedido.urlPagamento, "_blank");
});

// =============================================================
// 4. PROMOÇÕES  (Mutations registrar/cancelarInteresse + Subscription promocoes)
// =============================================================
let assinaturaPromocoes = null;
let emailAssinado = null;

async function enviarInteresse(acao) {
  const mensagem = $("msg-promocoes");
  const email = $("email").value.trim().toLowerCase();
  const categoria = $("categoria").value;

  if (!$("email").checkValidity()) {
    mostrarMensagem(mensagem, "Digite um e-mail válido.", "erro");
    return;
  }

  const mutation = acao === "registrar"
    ? `mutation ($email: String!, $categoria: String!) {
         registrarInteresse(email: $email, categoria: $categoria) { sucesso mensagem }
       }`
    : `mutation ($email: String!, $categoria: String!) {
         cancelarInteresse(email: $email, categoria: $categoria) { sucesso mensagem }
       }`;

  try {
    await graphql(mutation, { email, categoria });
    const nomeCategoria = categoria === "*" ? "todas as categorias" : `categoria ${categoria}`;
    const texto = acao === "registrar"
      ? `Pronto! ${email} vai receber promoções de ${nomeCategoria} aqui, em tempo real.`
      : `Pronto! ${email} não vai mais receber promoções de ${nomeCategoria}.`;
    mostrarMensagem(mensagem, texto, "ok");
    if (acao === "registrar") assinarPromocoes(email);
  } catch (erro) {
    mostrarMensagem(mensagem, `Não foi possível salvar: ${erro.message}.`, "erro");
  }
}

// Uma Subscription por e-mail. O Gateway só entrega as promoções das
// categorias em que esse e-mail está inscrito.
function assinarPromocoes(email) {
  if (emailAssinado === email) return;
  if (assinaturaPromocoes) assinaturaPromocoes.close();

  emailAssinado = email;
  assinaturaPromocoes = assinar(
    `subscription Promocoes($email: String!) {
      promocoes(email: $email) { id categoria descricao desconto criadaEm }
    }`,
    { email },
    (dados) => mostrarPromocao(dados.promocoes),
  );
  $("promo-status").textContent = `Ouvindo promoções para ${email}.`;
  try { localStorage.setItem("emailPromocoes", email); } catch (e) { /* sem storage */ }
}

function mostrarPromocao(p) {
  $("sem-promocoes").hidden = true;
  const item = document.createElement("li");
  item.className = "promocao nova";
  item.innerHTML = `
    <span class="selo" aria-hidden="true">${escapar(p.categoria)}</span>
    <div>
      <div class="promocao-titulo">${escapar(p.desconto)}% OFF na categoria ${escapar(p.categoria)}</div>
      <div class="promocao-texto">${escapar(p.descricao)} · ${escapar(p.criadaEm)}</div>
    </div>`;
  $("lista-promocoes").prepend(item);
}

$("form-interesse").addEventListener("submit", (evento) => {
  evento.preventDefault(); // impede o navegador de recarregar a página
  enviarInteresse("registrar");
});

$("botao-cancelar").addEventListener("click", () => enviarInteresse("cancelar"));

// Se este navegador já se inscreveu antes, volta a ouvir as promoções.
try {
  const salvo = localStorage.getItem("emailPromocoes");
  if (salvo) {
    $("email").value = salvo;
    assinarPromocoes(salvo);
  }
} catch (e) { /* sem storage */ }

// ---------------------------------------------------------------- Início
carregarProdutos();
carregarHistoricoPedidos();
renderizarCarrinho();
renderizarPedidos();
