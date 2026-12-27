// Web de RegAlert, etapa de consulta: muestra lo que ya hay y envía al bot de
// Telegram para subir, pagar o cambiar algo.
import { CONFIG } from "./config.js";
import { cerrarSesion, configurada, entrar, haySesion, pedir, volverDeTelegram } from "./sesion.js";

const $ = (selector) => document.querySelector(selector);
const esc = (valor) => String(valor ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);
const plural = (n, uno, varios) => `${n} ${n === 1 ? uno : varios}`;
const soles = (n) => `S/ ${Number(n).toFixed(2)}`;
const BOT = `https://t.me/${CONFIG.bot}`;

/** Una fecha sin hora es un día del calendario; con hora, se muestra en hora de Lima. */
function fecha(valor) {
  if (!valor) return "Sin fecha";
  const soloDia = valor.length === 10;
  return new Date(valor).toLocaleDateString("es-PE", {
    day: "numeric", month: "short", year: "numeric", timeZone: soloDia ? "UTC" : "America/Lima",
  });
}

const TRAZOS = {
  inicio: "M4 11l8-7 8 7v9h-5v-6H9v6H4z",
  documentos: "M6 3h8l4 4v14H6zM14 3v4h4M9 12h6M9 16h6",
  alertas: "M6 17V11a6 6 0 0112 0v6l1 1H5zM10 21h4",
  normas: "M5 4h6l1 1 1-1h6v15h-6l-1 1-1-1H5zM12 5v15",
  cuenta: "M12 12a4 4 0 100-8 4 4 0 000 8zM4 21c0-5 4-6 8-6s8 1 8 6",
  telegram: "M21 4L3 11l6 2 2 6 3-4 5 4zM9 13l12-9",
  menu: "M4 7h16M4 12h16M4 17h16",
  salir: "M10 4H5v16h5M14 8l4 4-4 4M18 12H9",
};
const icono = (nombre) => `<svg class="icono" viewBox="0 0 24 24" aria-hidden="true"><path d="${TRAZOS[nombre]}"/></svg>`;
const LOGO = `<div class="logo"><img src="icono.svg" width="30" height="30" alt="">RegAlert</div>`;
const MENU = [["inicio", "Inicio"], ["documentos", "Documentos"], ["alertas", "Alertas"], ["normas", "Normas"], ["cuenta", "Mi cuenta"]];

const TONO_ESTADO = { cotizado: "ambar", error: "rojo", pendiente_analisis: "azul", confirmado_ia: "azul", revisado: "verde" };
const TONO_NORMA = { vigente: "verde", derogada: "rojo", modificada: "ambar", derogada_parcialmente: "ambar", suspendida: "ambar" };
const SEVERIDAD = {
  alta: ["Alta", "rojo", "Corregir de inmediato"],
  media: ["Media", "ambar", "Dentro de 30 días"],
  baja: ["Baja", "", "En la próxima revisión anual"],
};
const OBSERVACIONES_POR_TANDA = 25;

const marca = (texto, tono = "") => `<span class="marca ${tono}">${esc(texto)}</span>`;
const enBot = (texto, clase = "") =>
  CONFIG.bot ? `<a class="boton ${clase}" href="${esc(BOT)}" target="_blank" rel="noopener">${icono("telegram")}${esc(texto)}</a>` : "";
const externo = (url, texto, clase = "") =>
  url ? `<a class="boton ${clase}" href="${esc(url)}" target="_blank" rel="noopener">${esc(texto)}</a>` : "";
const cabecera = (titulo, texto = "", acciones = "") =>
  `<div class="cabecera"><div><h1>${esc(titulo)}</h1>${texto ? `<p>${texto}</p>` : ""}</div>${acciones ? `<div class="acciones">${acciones}</div>` : ""}</div>`;
const ficha = (pares) =>
  `<dl>${pares.filter(([, v]) => v).map(([t, v]) => `<div><dt>${esc(t)}</dt><dd>${v}</dd></div>`).join("")}</dl>`;
const vacio = (titulo, texto, accion = "") => `<div class="vacio"><h2>${esc(titulo)}</h2><p>${esc(texto)}</p>${accion}</div>`;

function filaDocumento(d) {
  const detalle = [d.paginas && plural(d.paginas, "página", "páginas"), `subido el ${fecha(d.subido)}`].filter(Boolean).join(", ");
  return `<a class="fila" href="#documentos/${esc(d.id)}">${icono("documentos")}<span><b>${esc(d.nombre)}</b><small>${esc(detalle)}</small></span>${marca(d.estado_texto, TONO_ESTADO[d.estado])}</a>`;
}
const filaAlerta = (a, conTipo = true) =>
  `<a class="fila" href="#alertas/${encodeURIComponent(a.clave)}">${icono("alertas")}<span><b>Alerta ${esc(a.clave)}</b><small>${esc(a.titulo)}</small><small>${fecha(a.fecha)}</small></span>${conTipo && a.tipo ? marca(a.tipo) : ""}</a>`;

// --- Páginas. Cada una recibe la parte de la ruta que sigue y devuelve su HTML. ---

async function inicio() {
  const [{ documentos }, { alertas }] = await Promise.all([pedir("/documentos"), pedir("/alertas")]);
  const pendientes = documentos.filter((d) => d.estado === "cotizado" || d.estado === "error").length;
  return cabecera(
    "Inicio",
    pendientes ? `Tienes ${plural(pendientes, "documento que espera", "documentos que esperan")} una decisión tuya.` : "Tus documentos y las alertas más recientes de DIGEMID.",
    enBot("Subir un POES en Telegram", "principal"),
  ) + `<div class="dos">
    <section class="tarjeta"><header><h2>Tus documentos</h2><a href="#documentos">Ver todos</a></header>${
    documentos.slice(0, 5).map(filaDocumento).join("") || vacio("Aún no tienes documentos", "Envía el PDF de tu manual al bot y aparecerá aquí.")
  }</section>
    <section class="tarjeta"><header><h2>Últimas alertas</h2><a href="#alertas">Ver todas</a></header>${alertas.slice(0, 5).map((a) => filaAlerta(a, false)).join("")}</section>
  </div>`;
}

async function documentos(id) {
  if (id) return await documento(id);
  const { documentos: lista } = await pedir("/documentos");
  return cabecera("Documentos", "Los manuales de procedimientos que enviaste a RegAlert.", enBot("Subir un POES en Telegram", "principal")) +
    `<section class="tarjeta">${
      lista.map(filaDocumento).join("") || vacio("Aún no tienes documentos", "Envía el PDF de tu manual al bot y aparecerá aquí.")
    }</section>`;
}

/** Documento abierto. `abierta` es el índice de la observación desplegada. */
let doc = null;

async function documento(id) {
  const d = await pedir(`/documentos/${encodeURIComponent(id)}`);
  const conRespaldo = d.observaciones.some((o) => o.respaldada);
  doc = { d, id, origen: conRespaldo ? "respaldo" : "ia", severidad: "", limite: OBSERVACIONES_POR_TANDA, abierta: -1, pagina: 0 };
  const acciones = `<button data-hacer="abrir" data-que="archivo">Abrir el PDF enviado</button>` +
    (d.informe ? `<button class="principal" data-hacer="abrir" data-que="informe">Abrir el informe</button>` : "");
  const datos = `<section class="tarjeta"><header><h2>Datos del documento</h2></header><div class="relleno">${
    ficha([
      ["Estado", marca(d.estado_texto, TONO_ESTADO[d.estado])],
      ["Páginas", d.paginas],
      ["Procedimientos encontrados", d.analisis?.procedimientos],
      ["Texto que se pudo leer", d.analisis?.lectura_pct != null ? `${Math.round(d.analisis.lectura_pct)} %` : ""],
      ["Subido", fecha(d.subido)],
      ["Revisado", d.revisado ? fecha(d.revisado) : ""],
      ["Tu avance", d.avance ? `${plural(d.avance.levantadas, "levantada", "levantadas")}, ${d.avance.por_confirmar} por confirmar, ${d.avance.no_aplica} no aplican` : ""],
    ])
  }</div></section>`;
  const orden = avisosDeEstructura(d.analisis);

  if (d.estado !== "revisado") {
    return cabecera(d.nombre, "", acciones) + notaDeEstado(d) + `<div class="dos"><div class="pila">${orden}</div>${datos}</div>`;
  }
  const informe = d.informe ? "" : `<div class="nota azul"><p>El informe en PDF de esta revisión está en tu chat de Telegram.</p></div>`;
  const sinRevisar = d.sin_revisar
    ? `<div class="nota ambar"><p>${plural(d.sin_revisar, "parte del manual no se pudo revisar", "partes del manual no se pudieron revisar")}. Que no tenga observaciones no significa que esté conforme.</p></div>`
    : "";
  return cabecera(d.nombre, "Revisión asistida por IA. El Director Técnico confirma cada observación antes de aplicarla.", acciones) +
    informe + sinRevisar + `<div id="observaciones"></div><div class="dos seccion"><div class="pila">${orden}</div>${datos}</div>`;
}

function notaDeEstado(d) {
  const textos = {
    pendiente_analisis: ["azul", "Estamos leyendo tu documento. Te avisaremos por Telegram cuando termine."],
    cotizado: ["ambar", `El análisis inicial está listo.${d.precio ? ` La revisión completa cuesta ${soles(d.precio)}.` : ""} Decide en Telegram si quieres continuar.`],
    confirmado_ia: ["azul", "La revisión está en curso. El informe llegará a tu chat de Telegram."],
    cancelado: ["", "Cancelaste la revisión de este documento."],
    error: ["rojo", "No pudimos procesar este archivo. Vuelve a enviarlo por Telegram; si es un escaneo, prueba con uno más nítido."],
  };
  const [tono, texto] = textos[d.estado] ?? ["azul", "El documento está en proceso."];
  const boton = d.estado === "cotizado" || d.estado === "error" ? enBot("Abrir el bot") : "";
  return `<div class="nota ${tono}"><p>${esc(texto)}</p>${boton}</div>`;
}

function avisosDeEstructura(a) {
  const grupos = a
    ? [["Páginas faltantes", a.incompletos], ["Índice que no coincide", a.indice], ["Fecha de vigencia vencida", a.vigencia_vencida], ["Avisos", a.avisos]]
      .filter(([, lista]) => lista.length)
    : [];
  if (!a) return "";
  const cuerpo = grupos.length
    ? ficha(grupos.map(([t, lista]) => [t, `<ul>${lista.map((x) => `<li>${esc(x)}</li>`).join("")}</ul>`]))
    : "<p>El índice, las páginas y las fechas del manual coinciden.</p>";
  return `<section class="tarjeta"><header><h2>Orden del manual</h2></header><div class="relleno">${cuerpo}</div></section>`;
}

function observacionesVisibles() {
  return doc.d.observaciones.map((o, i) => ({ ...o, i }))
    .filter((o) => o.respaldada === (doc.origen === "respaldo") && (!doc.severidad || o.severidad === doc.severidad));
}

function pintarObservaciones() {
  const caja = $("#observaciones");
  if (!caja) return;
  const todas = doc.d.observaciones;
  if (!todas.length) {
    caja.innerHTML = `<section class="tarjeta">${vacio("Sin observaciones", "La revisión no encontró observaciones en las partes que pudo leer.")}</section>`;
    return;
  }
  const respaldadas = todas.filter((o) => o.respaldada).length;
  const filtro = (clave, valor, texto) =>
    `<button class="filtro" data-hacer="filtrar" data-clave="${clave}" data-valor="${valor}" aria-pressed="${doc[clave] === valor}">${texto}</button>`;
  const visibles = observacionesVisibles();
  const mostradas = visibles.slice(0, doc.limite);
  caja.innerHTML = `<div class="herramientas" role="group" aria-label="Filtrar observaciones">
      ${filtro("origen", "respaldo", `Con respaldo de la norma (${respaldadas})`)}
      ${filtro("origen", "ia", `Sugerencias de la IA (${todas.length - respaldadas})`)}
      <select id="severidad" aria-label="Severidad"><option value="">Todas las severidades</option>${
    Object.entries(SEVERIDAD).map(([k, [t]]) => `<option value="${k}" ${doc.severidad === k ? "selected" : ""}>${t}</option>`).join("")
  }</select></div>
    <div class="revision"><div><section class="tarjeta">${
    mostradas.map(observacion).join("") || vacio("Nada con este filtro", "Prueba con otra severidad o cambia de grupo.")
  }</section>${
    visibles.length > mostradas.length ? `<div class="paginas"><small>${mostradas.length} de ${visibles.length}</small><button data-hacer="mas">Mostrar más</button></div>` : ""
  }</div>${mesa()}</div>`;
  cargarPagina();
}

function observacion(o) {
  const [nombre, tono, plazo] = SEVERIDAD[o.severidad];
  const abierta = o.i === doc.abierta;
  const lugar = [o.procedimiento, o.pagina && `página ${o.pagina}`].filter(Boolean).join(", ");
  const norma = [o.norma, o.articulo].filter(Boolean).join(", ");
  const detalle = !abierta ? "" : `<div>${
    ficha([
      ["Qué hacer", o.accion && esc(o.accion)],
      ["Norma", norma && esc(norma)],
      ["Lo que dice la norma", o.cita && `<q>${esc(o.cita)}</q>`],
      ["Lo que dice tu manual", (o.texto_actual || o.en_manual) && esc(o.texto_actual || o.en_manual)],
      ["Texto propuesto", o.texto_propuesto && `<div class="propuesto"><p>${esc(o.texto_propuesto)}</p><button data-hacer="copiar">Copiar texto</button></div>`],
      ["Evidencia que debes tener", o.evidencia.length && `<ul>${o.evidencia.map((e) => `<li>${esc(e)}</li>`).join("")}</ul>`],
      ["Plazo sugerido", plazo],
    ])
  }${o.pagina ? mesa() : ""}</div>`;
  return `<div class="obs ${abierta ? "abierta" : ""}"><button data-hacer="observacion" data-i="${o.i}" aria-expanded="${abierta}">${marca(nombre, tono)}<span>${esc(o.descripcion)}<small>${esc(lugar)}</small></span></button>${detalle}</div>`;
}

const mesa = () =>
  `<div class="mesa"><div><span>Tu manual</span><span class="numero"></span></div><div class="hoja" tabindex="0" aria-label="Texto de la página">Elige una observación para ver la página de tu manual.</div></div>`;

async function cargarPagina() {
  const o = doc.d.observaciones[doc.abierta];
  if (!o) return;
  const poner = (html) => {
    document.querySelectorAll(".mesa .hoja").forEach((h) => (h.innerHTML = html));
    document.querySelectorAll(".mesa .numero").forEach((n) => (n.textContent = o.pagina ? `Página ${o.pagina}` : ""));
  };
  if (!o.pagina) return poner("Esta observación es sobre todo el manual, no sobre una página.");
  poner("Cargando la página…");
  const abierta = doc.abierta;
  const actual = doc;
  let html;
  try {
    const { texto } = await pedir(`/documentos/${encodeURIComponent(doc.id)}/paginas/${o.pagina}`);
    html = resaltar(texto, o.texto_actual || o.en_manual) || "Esta página no tiene texto que se pueda leer.";
  } catch (error) {
    if (error.estado === 401) return fallo(error);
    html = esc(error.message);
  }
  if (doc === actual && doc.abierta === abierta) {
    poner(html);
    document.querySelectorAll(".hoja mark").forEach((m) => (m.closest(".hoja").scrollTop = m.offsetTop - m.closest(".hoja").offsetTop - 60));
  }
}

/** Marca el fragmento dentro de la página aunque cambien los saltos de línea. */
function resaltar(texto, fragmento) {
  const palabras = (fragmento ?? "").trim().split(/\s+/).filter(Boolean).map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
  const hallado = palabras.length > 1 ? texto.match(new RegExp(palabras.join("\\s+"), "i")) : null;
  if (!hallado) return esc(texto);
  const fin = hallado.index + hallado[0].length;
  return `${esc(texto.slice(0, hallado.index))}<mark>${esc(hallado[0])}</mark>${esc(texto.slice(fin))}`;
}

const paginador = (ruta, filtros, r) => {
  const ultima = Math.max(1, Math.ceil(r.total / r.por_pagina));
  if (ultima === 1) return "";
  const enlace = (n, texto) =>
    n < 1 || n > ultima ? "<span></span>" : `<a class="boton" href="#${ruta}?${esc(new URLSearchParams({ ...filtros, pagina: n }))}">${texto}</a>`;
  return `<div class="paginas">${enlace(r.pagina - 1, "Anterior")}<small>Página ${r.pagina} de ${ultima}</small>${enlace(r.pagina + 1, "Siguiente")}</div>`;
};
const buscador = (etiqueta, q) =>
  `<input type="search" id="buscar" placeholder="${etiqueta}" aria-label="${etiqueta}" value="${esc(q)}" maxlength="80">`;

async function alertas(clave, filtros) {
  if (clave) return await alerta(clave);
  const r = await pedir(`/alertas?${new URLSearchParams(filtros)}`);
  return cabecera("Alertas", `${plural(r.total, "alerta de DIGEMID", "alertas de DIGEMID")}${filtros.q ? ` para «${esc(filtros.q)}»` : ""}. La más reciente va primero.`) +
    `<div class="herramientas">${buscador("Buscar por número o producto", filtros.q)}</div>
    <section class="tarjeta">${r.alertas.map((a) => filaAlerta(a)).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la alerta. Para confirmar un lote, revisa siempre el PDF oficial.")}</section>${paginador("alertas", filtros, r)}`;
}

async function alerta(clave) {
  const a = await pedir(`/alertas/${encodeURIComponent(clave)}`);
  // Une las líneas cortadas del PDF y separa los puntos numerados.
  const parrafos = a.texto.split(/\n\s*(?=\d{1,2}\.\s)/).map((p) => p.replace(/\s+/g, " ").trim()).filter(Boolean);
  return cabecera(`Alerta ${a.clave}`, esc(a.titulo), externo(a.pdf, "Abrir el PDF oficial", "principal") + externo(a.ficha, "Ver en DIGEMID")) +
    `<div class="nota ambar"><p>Compara el producto y el lote con el PDF oficial de DIGEMID. El texto de abajo se leyó automáticamente y puede tener errores.</p></div>
    <div class="dos"><section class="tarjeta"><header><h2>Texto de la alerta</h2></header><div class="relleno">${
      parrafos.map((p) => `<p>${esc(p)}</p>`).join("") || "<p>Esta alerta aún no tiene texto. Abre el PDF oficial.</p>"
    }</div></section>
    <section class="tarjeta"><header><h2>Datos</h2></header><div class="relleno">${ficha([["Publicada", fecha(a.fecha)], ["Tipo", a.tipo && marca(a.tipo)]])}</div></section></div>`;
}

const ESTADOS_NORMA = {
  vigente: "Vigente", modificada: "Modificada", derogada: "Derogada", derogada_parcialmente: "Derogada en parte",
  suspendida: "Suspendida", proyecto: "Proyecto", sin_verificar: "Sin verificar",
};

async function normas(_, filtros) {
  const r = await pedir(`/normas?${new URLSearchParams(filtros)}`);
  const fila = (n) =>
    `<div class="fila">${icono("normas")}<span><b>${esc(n.titulo)}</b><small>${
      [n.clave, n.fecha ? fecha(n.fecha) : n.anio, n.por && `por ${n.por}`].filter(Boolean).map(esc).join(", ")
    }</small>${n.nota ? `<small>${esc(n.nota)}</small>` : ""}</span>${marca(ESTADOS_NORMA[n.estado] ?? n.estado_texto, TONO_NORMA[n.estado])}${externo(n.enlace, "Abrir")}</div>`;
  return cabecera("Normas", `${plural(r.total, "norma", "normas")} en la base de RegAlert. «Sin verificar» quiere decir que aún no confirmamos si sigue vigente.`) +
    `<div class="herramientas">${buscador("Buscar por número o tema", filtros.q)}<select id="estado" aria-label="Estado de la norma"><option value="">Todos los estados</option>${
      Object.entries(ESTADOS_NORMA).map(([k, t]) => `<option value="${k}" ${filtros.estado === k ? "selected" : ""}>${t}</option>`).join("")
    }</select></div>
    <section class="tarjeta">${r.normas.map(fila).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la norma.")}</section>${paginador("normas", filtros, r)}`;
}

async function cuenta() {
  const c = await pedir("/cuenta");
  const plan = c.plan ? `Plan ${c.plan}` : "Sin plan activo";
  return cabecera("Mi cuenta", c.nombre ? esc(c.nombre) : "", enBot("Cambiar de plan en Telegram")) + `<div class="dos">
    <section class="tarjeta"><header><h2>Pagos</h2></header>${
    c.pagos.map((p) => `<div class="fila"><span><b>${esc(p.concepto)}</b><small>${fecha(p.fecha)}${p.operacion ? `, operación ${esc(p.operacion)}` : ""}</small></span>${marca(p.estado === "confirmado" ? "Confirmado" : p.estado === "rechazado" ? "Rechazado" : "Por verificar", p.estado === "confirmado" ? "verde" : "ambar")}<b>${soles(p.monto)}</b></div>`).join("") ||
    vacio("Sin pagos", "Cuando pagues un plan o una revisión, aparecerá aquí.")
  }</section>
    <section class="tarjeta"><header><h2>Plan</h2></header><div class="relleno">${ficha([["Plan actual", esc(plan)], ["Vence", c.plan_vence && fecha(c.plan_vence)]])}</div></section></div>`;
}

// --- Navegación ---

const PAGINAS = { inicio, documentos, alertas, normas, cuenta };

function leerRuta() {
  const [camino, consulta = ""] = location.hash.slice(1).split("?");
  const [nombre, ...resto] = camino.split("/");
  const filtros = Object.fromEntries([...new URLSearchParams(consulta)].filter(([, v]) => v));
  return { nombre: Object.hasOwn(PAGINAS, nombre) ? nombre : "inicio", parte: decodeURIComponent(resto.join("/")), filtros };
}

let turno = 0;

async function pintar() {
  if (!haySesion()) return pintarEntrada();
  const { nombre, parte, filtros } = leerRuta();
  const mio = ++turno;
  if (!$("#app")) pintarMarco();
  document.body.classList.remove("menu-abierto");
  document.querySelectorAll("nav a").forEach((a) =>
    a.getAttribute("href") === `#${nombre}` ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current")
  );
  document.title = `${MENU.find(([k]) => k === nombre)[1]} | RegAlert`;
  const main = $("main");
  const buscando = document.activeElement?.id === "buscar";
  main.setAttribute("aria-busy", "true");
  if (!buscando) main.innerHTML = `<p class="suave">Cargando…</p>`;
  try {
    const html = await PAGINAS[nombre](parte, filtros);
    if (mio !== turno) return;
    const cursor = $("#buscar")?.selectionStart;
    const escrito = $("#buscar")?.value;
    main.innerHTML = html;
    if (nombre === "documentos" && parte) pintarObservaciones();
    if (buscando && $("#buscar")) {
      $("#buscar").value = escrito;
      $("#buscar").focus();
      $("#buscar").setSelectionRange(cursor, cursor);
    } else {
      main.focus({ preventScroll: true });
      scrollTo(0, 0);
    }
  } catch (error) {
    if (mio === turno) fallo(error);
  } finally {
    if (mio === turno) main.removeAttribute("aria-busy");
  }
}

function fallo(error) {
  if (error.estado === 401) {
    cerrarSesion();
    return pintarEntrada(error.message);
  }
  if (error.estado === undefined) console.error(error);
  const texto = error.estado === undefined ? "Algo falló al mostrar esta página." : error.message;
  $("main").innerHTML = `<section class="tarjeta">${vacio("No pudimos mostrar esto", texto, `<button data-hacer="reintentar">Intentar de nuevo</button>`)}</section>`;
}

function pintarMarco() {
  $("#raiz").innerHTML = `<div id="app"><aside><div>${LOGO}<nav aria-label="Principal">${
    MENU.map(([k, t]) => `<a href="#${k}">${icono(k)}${t}</a>`).join("")
  }</nav><div class="quien"><button class="salir" data-hacer="salir">${icono("salir")}Salir</button></div></div></aside>
    <div><div class="movil"><button data-hacer="menu" aria-label="Abrir el menú">${icono("menu")}</button><b>RegAlert</b></div><main tabindex="-1"></main></div></div>`;
}

function pintarEntrada(mensaje = "") {
  document.title = "Entrar | RegAlert";
  document.body.classList.remove("menu-abierto");
  const lista = configurada();
  $("#raiz").innerHTML = `<div class="entrada"><div>${LOGO}<h1>Tus documentos y las alertas de DIGEMID, en una sola página</h1><ul>
      <li>${icono("documentos")}Consulta la revisión de tus manuales con la página al lado</li>
      <li>${icono("alertas")}Busca alertas y abre su PDF oficial</li>
      <li>${icono("normas")}Revisa qué normas fueron modificadas o derogadas</li></ul></div>
    <main tabindex="-1"><h1>Entrar</h1><p>Usa la misma cuenta de Telegram con la que hablas con el bot. No necesitas otra contraseña.</p>${
    mensaje || !lista ? `<div class="nota ambar" role="alert"><p>${esc(mensaje || "La web aún no está activada.")}</p></div>` : ""
  }<button class="principal" data-hacer="entrar" ${lista ? "" : "disabled"}>${icono("telegram")}Entrar con Telegram</button>${enBot("Abrir el bot")}</main></div>`;
}

let relojAviso;
function avisar(texto) {
  $("#aviso").textContent = texto;
  clearTimeout(relojAviso);
  relojAviso = setTimeout(() => ($("#aviso").textContent = ""), 4000);
}

const ACCIONES = {
  entrar: (b) => {
    b.disabled = true;
    return entrar();
  },
  salir: () => {
    cerrarSesion();
    turno++;
    doc = null;
    pintarEntrada();
  },
  menu: () => {
    document.body.classList.add("menu-abierto");
    $("nav a").focus();
  },
  reintentar: pintar,
  filtrar: (b) => {
    Object.assign(doc, { [b.dataset.clave]: b.dataset.valor, limite: OBSERVACIONES_POR_TANDA, abierta: -1 });
    pintarObservaciones();
    $(`[data-valor="${b.dataset.valor}"]`)?.focus();
  },
  mas: () => {
    doc.limite += OBSERVACIONES_POR_TANDA;
    pintarObservaciones();
  },
  observacion: (b) => {
    const i = Number(b.dataset.i);
    doc.abierta = doc.abierta === i ? -1 : i;
    pintarObservaciones();
    $(`[data-i="${i}"]`)?.focus({ preventScroll: true });
    $(`[data-i="${i}"]`)?.scrollIntoView({ block: "nearest" });
  },
  copiar: async () => {
    await navigator.clipboard.writeText(doc.d.observaciones[doc.abierta].texto_propuesto);
    avisar("Texto copiado");
  },
  // La pestaña se abre antes de pedir el enlace; si no, el navegador la bloquea.
  abrir: async (b) => {
    const pestana = open("about:blank", "_blank");
    if (pestana) pestana.opener = null;
    try {
      const { enlace } = await pedir(`/documentos/${encodeURIComponent(doc.id)}/${b.dataset.que}`);
      if (pestana) pestana.location.replace(enlace);
      else location.assign(enlace);
    } catch (error) {
      pestana?.close();
      throw error;
    }
  },
};

document.addEventListener("click", async (evento) => {
  if (document.body.classList.contains("menu-abierto") && !evento.target.closest("aside, .movil")) {
    document.body.classList.remove("menu-abierto");
  }
  const boton = evento.target.closest("[data-hacer]");
  if (!boton) return;
  try {
    await ACCIONES[boton.dataset.hacer](boton);
  } catch (error) {
    error.estado === 401 ? fallo(error) : avisar(error.estado === undefined ? "No se pudo completar. Intenta de nuevo." : error.message);
  }
});
document.addEventListener("keydown", (evento) => {
  if (evento.key === "Escape") document.body.classList.remove("menu-abierto");
});

const irConFiltros = (cambios) => {
  const { nombre, filtros } = leerRuta();
  const nuevos = Object.entries({ ...filtros, ...cambios, pagina: "" }).filter(([, v]) => v);
  history.replaceState(null, "", `#${nombre}${nuevos.length ? `?${new URLSearchParams(nuevos)}` : ""}`);
  return pintar();
};
let relojBusqueda;
document.addEventListener("input", ({ target }) => {
  if (target.id !== "buscar") return;
  clearTimeout(relojBusqueda);
  relojBusqueda = setTimeout(() => target.isConnected && irConFiltros({ q: target.value.trim() }), 350);
});
document.addEventListener("change", ({ target }) => {
  if (target.id === "estado") irConFiltros({ estado: target.value });
  if (target.id === "severidad") {
    Object.assign(doc, { severidad: target.value, limite: OBSERVACIONES_POR_TANDA, abierta: -1 });
    pintarObservaciones();
  }
});
addEventListener("hashchange", pintar);

try {
  await volverDeTelegram();
  await pintar();
} catch (error) {
  pintarEntrada(error.message);
}
