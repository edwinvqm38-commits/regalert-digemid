// Web de RegAlert, etapa de consulta: muestra lo que ya hay y envía al bot de
// Telegram para subir, pagar o cambiar algo.
import { aro, envase, HOJA } from "./dibujos.js";
import { enBot, esc, externo, icono, LOGO, marca } from "./piezas.js";
import { PLANES } from "./planes.js";
import { chatDelPlan, ingreso, portada, RECORRIDO } from "./portada.js";
import {
  abrirDemo,
  cerrarSesion,
  configurada,
  enDemo,
  entrarConCodigo,
  faltaVincular,
  haySesion,
  irAGoogle,
  pedir,
  quitarGoogle,
  volverDeGoogle,
} from "./sesion.js";

const $ = (selector) => document.querySelector(selector);
const plural = (n, uno, varios) => `${n} ${n === 1 ? uno : varios}`;
const soles = (n) => `S/ ${Number(n).toFixed(2)}`;

/** Una fecha sin hora es un día del calendario; con hora, se muestra en hora de Lima. */
function fecha(valor) {
  if (!valor) return "Sin fecha";
  const soloDia = valor.length === 10;
  return new Date(valor).toLocaleDateString("es-PE", {
    day: "numeric", month: "short", year: "numeric", timeZone: soloDia ? "UTC" : "America/Lima",
  });
}

const MENU = [["inicio", "Inicio"], ["documentos", "Documentos"], ["alertas", "Alertas"], ["normas", "Normas"], ["cuenta", "Mi cuenta"]];

const TONO_ESTADO = { cotizado: "ambar", error: "rojo", pendiente_analisis: "azul", confirmado_ia: "azul", revisado: "verde" };
const TONO_NORMA = { vigente: "verde", derogada: "rojo", modificada: "ambar", derogada_parcialmente: "ambar", suspendida: "ambar" };
const SEVERIDAD = {
  alta: ["Alta", "rojo", "Corregir de inmediato"],
  media: ["Media", "ambar", "Dentro de 30 días"],
  baja: ["Baja", "", "En la próxima revisión anual"],
};
const TONO_ALERTA = { seguridad: "ambar", falsificado: "rojo", retiro: "rojo", sin_registro: "rojo", venta_ilegal: "rojo" };
const OBSERVACIONES_POR_TANDA = 25;

const cabecera = (titulo, texto = "", acciones = "") =>
  `<div class="cabecera"><div><h1>${esc(titulo)}</h1>${texto ? `<p>${texto}</p>` : ""}</div>${acciones ? `<div class="acciones">${acciones}</div>` : ""}</div>`;
const ficha = (pares) =>
  `<dl>${pares.filter(([, v]) => v).map(([t, v]) => `<div><dt>${esc(t)}</dt><dd>${v}</dd></div>`).join("")}</dl>`;
const vacio = (titulo, texto, accion = "") => `<div class="vacio"><h2>${esc(titulo)}</h2><p>${esc(texto)}</p>${accion}</div>`;

function filaDocumento(d) {
  const detalle = [d.paginas && plural(d.paginas, "página", "páginas"), `subido el ${fecha(d.subido)}`].filter(Boolean).join(", ");
  return `<a class="fila" href="#documentos/${esc(d.id)}">${HOJA}<span><b>${esc(d.nombre)}</b><small>${esc(detalle)}</small></span>${marca(d.estado_texto, TONO_ESTADO[d.estado])}</a>`;
}
const filaAlerta = (a, conTipo = true) =>
  `<a class="fila alta" href="#alertas/${encodeURIComponent(a.clave)}">${envase(a.tipo)}<span><b>${esc(a.titulo)}</b><small>Alerta ${esc(a.clave)}, ${fecha(a.fecha)}</small></span>${conTipo && a.tipo ? marca(a.tipo_texto, TONO_ALERTA[a.tipo]) : ""}</a>`;

// --- Páginas. Cada una recibe la parte de la ruta que sigue y devuelve su HTML. ---

/** Lo que cada documento le pide a su dueño, de lo más a lo menos urgente. */
const TAREAS = {
  error: ["rojo", "Volver a enviar", "No se pudo leer el archivo"],
  cotizado: ["ambar", "Decidir la revisión de", "El análisis inicial está listo"],
  revisado: ["azul", "Ver las observaciones de", "Revisión terminada"],
};

async function inicio() {
  const [{ documentos }, { alertas, total }] = await Promise.all([pedir("/documentos"), pedir("/alertas")]);
  const contar = (...estados) => documentos.filter((d) => estados.includes(d.estado)).length;
  const esperan = contar("cotizado", "error");
  const revisados = contar("revisado");
  const tareas = Object.keys(TAREAS).flatMap((estado) => documentos.filter((d) => d.estado === estado)).slice(0, 5);
  const primera = tareas[0];
  const titulo = esperan
    ? `${plural(esperan, "documento espera", "documentos esperan")} tu decisión`
    : documentos.length ? "Tus manuales están al día" : "Empieza con el manual que ya tienes";
  const texto = esperan
    ? `Lo primero: ${primera.nombre}`
    : documentos.length ? "No hay decisiones pendientes." : "Envía el PDF al bot. El análisis inicial es gratis y aparecerá aquí.";
  const cifras = [
    ["documentos", documentos.length, "Manuales enviados"],
    ["documentos", esperan, "Esperan tu decisión"],
    ["documentos", contar("pendiente_analisis", "confirmado_ia"), "En proceso"],
    ["alertas", total, "Alertas de DIGEMID"],
  ];
  return `<section class="panel"><div><h1>${titulo}</h1><p>${esc(texto)}</p></div>${
    documentos.length ? aro(revisados, documentos.length, "manuales<br>revisados") : ""
  }<div class="acciones">${
    primera ? `<a class="boton claro" href="#documentos/${esc(primera.id)}">Abrir documento</a>` : ""
  }${enBot("Subir un POES", primera ? "velo" : "claro")}</div></section>
  <div class="cifras">${cifras.map(([ruta, n, t]) => `<a href="#${ruta}"><b>${n}</b><small>${t}</small></a>`).join("")}</div>
  <div class="dos"><section class="tarjeta"><header><h2>Qué hacer ahora</h2><a href="#documentos">Ver documentos</a></header>${
    tareas.map((d) => {
      const [tono, accion, motivo] = TAREAS[d.estado];
      return `<a class="fila" href="#documentos/${esc(d.id)}"><span class="cuadro ${tono}">${icono("documentos")}</span><span><b>${accion} ${esc(d.nombre)}</b><small>${motivo}</small></span>${icono("sigue")}</a>`;
    }).join("") || vacio(documentos.length ? "Nada pendiente" : "Aún no tienes documentos", documentos.length ? "Te avisamos por Telegram cuando termine lo que está en proceso." : "Envía el PDF de tu manual al bot y aparecerá aquí.")
  }</section>
    <section class="tarjeta"><header><h2>Últimas alertas</h2><a href="#alertas">Ver todas</a></header>${
    alertas.slice(0, 5).map((a) => filaAlerta(a, false)).join("")
  }</section></div>`;
}

async function documentos(id) {
  if (id) return await documento(id);
  const { documentos: lista } = await pedir("/documentos");
  return cabecera("Documentos", "Los manuales de procedimientos que enviaste a RegAlert.", enBot("Subir un POES en Telegram", "principal")) +
    `<section class="tarjeta">${
      lista.map(filaDocumento).join("") || vacio("Aún no tienes documentos", "Envía el PDF de tu manual al bot y aparecerá aquí.")
    }</section>`;
}

const VOLVER = `<a class="volver" href="#documentos">Volver a documentos</a>`;

/** Documento abierto. `abierta` es el índice de la observación desplegada. */
let doc = null;

async function documento(id) {
  const d = await pedir(`/documentos/${encodeURIComponent(id)}`);
  const conRespaldo = d.observaciones.some((o) => o.respaldada);
  doc = { d, id, origen: conRespaldo ? "respaldo" : "ia", severidad: "", limite: OBSERVACIONES_POR_TANDA, abierta: -1, pagina: 0 };
  const acciones = `<button data-hacer="abrir" data-que="archivo">Abrir mi PDF</button>` +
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
    return VOLVER + cabecera(d.nombre, "", acciones) + notaDeEstado(d) + `<div class="dos"><div class="pila">${orden}</div>${datos}</div>`;
  }
  const informe = d.informe ? "" : `<div class="nota azul"><p>El informe en PDF de esta revisión está en tu chat de Telegram.</p></div>`;
  const sinRevisar = d.sin_revisar
    ? `<div class="nota ambar"><p>${plural(d.sin_revisar, "parte del manual no se pudo revisar", "partes del manual no se pudieron revisar")}. Que no tenga observaciones no significa que esté conforme.</p></div>`
    : "";
  return VOLVER + cabecera(d.nombre, "Revisión asistida por IA. El Director Técnico confirma cada observación antes de aplicarla.", acciones) +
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
    `<div class="herramientas">${buscador("Busca un producto o número", filtros.q)}</div>
    <section class="tarjeta">${r.alertas.map((a) => filaAlerta(a)).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la alerta. Para confirmar un lote, revisa siempre el PDF oficial.")}</section>${paginador("alertas", filtros, r)}`;
}

async function alerta(clave) {
  const a = await pedir(`/alertas/${encodeURIComponent(clave)}`);
  // Une las líneas cortadas del PDF y separa los puntos numerados.
  const parrafos = a.texto.split(/\n\s*(?=\d{1,2}\.\s)/).map((p) => p.replace(/\s+/g, " ").trim()).filter(Boolean);
  return `<a class="volver" href="#alertas">Volver a alertas</a><section class="panel aviso"><div><h1>${esc(a.titulo)}</h1><p>Alerta ${esc(a.clave)}, ${fecha(a.fecha)}${a.tipo ? `. ${esc(a.tipo_texto)}` : ""}</p></div>${envase(a.tipo)}<div class="acciones">${
    externo(a.pdf, "Abrir el PDF oficial", "claro")
  }${externo(a.ficha, "Ver en DIGEMID", "velo")}</div></section>
    <div class="nota ambar"><p>Compara el producto y el lote con el PDF oficial. El texto de abajo se leyó automáticamente y puede tener errores.</p></div>
    <section class="tarjeta"><header><h2>Texto de la alerta</h2></header><div class="relleno lectura">${
      parrafos.map((p) => `<p>${esc(p)}</p>`).join("") || "<p>Esta alerta aún no tiene texto. Abre el PDF oficial.</p>"
    }</div></section>`;
}

const ESTADOS_NORMA = {
  vigente: "Vigente", modificada: "Modificada", derogada: "Derogada", derogada_parcialmente: "Derogada en parte",
  suspendida: "Suspendida", proyecto: "Proyecto", sin_verificar: "Sin verificar",
};

async function normas(_, filtros) {
  const r = await pedir(`/normas?${new URLSearchParams(filtros)}`);
  const fila = (n) =>
    `<div class="fila"><span class="cuadro ${TONO_NORMA[n.estado] ?? ""}">${icono("normas")}</span><span><b>${esc(n.titulo)}</b><small>${
      [n.fecha ? fecha(n.fecha) : n.anio, n.por && `${ESTADOS_NORMA[n.estado]} por ${n.por}`].filter(Boolean).map(esc).join(". ")
    }</small>${n.nota ? `<small>${esc(n.nota)}</small>` : ""}</span>${marca(ESTADOS_NORMA[n.estado] ?? n.estado_texto, TONO_NORMA[n.estado])}${externo(n.enlace, "Abrir")}</div>`;
  return cabecera("Normas", `${plural(r.total, "norma", "normas")} en la base de RegAlert. «Sin verificar» quiere decir que aún no confirmamos si sigue vigente.`) +
    `<div class="herramientas">${buscador("Busca por número, como 014-2011", filtros.q)}<select id="estado" aria-label="Estado de la norma"><option value="">Todos los estados</option>${
      Object.entries(ESTADOS_NORMA).map(([k, t]) => `<option value="${k}" ${filtros.estado === k ? "selected" : ""}>${t}</option>`).join("")
    }</select></div>
    <section class="tarjeta">${r.normas.map(fila).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la norma.")}</section>${paginador("normas", filtros, r)}`;
}

async function cuenta() {
  const c = await pedir("/cuenta");
  const planes = PLANES.map(({ nombre, precio, para, incluye }) =>
    `<section class="tarjeta plan ${c.plan === nombre ? "actual" : ""}"><b>${nombre}</b><strong>S/ ${precio}</strong><p>${para}. ${incluye[0]}.</p>${
      c.plan === nombre ? marca("Tu plan actual", "azul") : enBot("Pedir en Telegram")
    }</section>`
  ).join("");
  const plan = c.plan ? `Plan ${c.plan}` : "Sin plan activo";
  const vence = c.plan_vence ? `, vence el ${fecha(c.plan_vence)}` : "";
  return cabecera("Mi cuenta", `${c.nombre ? `${esc(c.nombre)}. ` : ""}${esc(plan)}${vence}.`) +
    `<div class="planes">${planes}</div><section class="tarjeta"><header><h2>Pagos</h2></header>${
      c.pagos.map((p) => `<div class="fila"><span><b>${esc(p.concepto)}</b><small>${fecha(p.fecha)}${p.operacion ? `, operación ${esc(p.operacion)}` : ""}</small></span>${marca(p.estado === "confirmado" ? "Confirmado" : p.estado === "rechazado" ? "Rechazado" : "Por verificar", p.estado === "confirmado" ? "verde" : "ambar")}<strong>${soles(p.monto)}</strong></div>`).join("") ||
      vacio("Sin pagos", "Cuando pagues un plan o una revisión, aparecerá aquí.")
    }</section>${
      c.google
        ? `<section class="tarjeta"><header><h2>Google</h2></header><div class="fila"><span><b>Entras también con tu cuenta de Google</b><small>Solo guardamos su identificador, no tu correo.</small></span><button data-hacer="quitar-google">Quitar</button></div></section>`
        : ""
    }`;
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
  if (!haySesion()) return configurada() && /^#entrar\b/.test(location.hash) ? pintarIngreso() : pintarEntrada();
  const { nombre, parte, filtros } = leerRuta();
  const mio = ++turno;
  if (!$("#app")) pintarMarco();
  document.querySelectorAll("nav a, .barra a").forEach((a) =>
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
    return configurada() ? pintarIngreso(error.message) : pintarEntrada(error.message);
  }
  if (error.estado === undefined) console.error(error);
  const texto = error.estado === undefined ? "Algo falló al mostrar esta página." : error.message;
  $("main").innerHTML = `<section class="tarjeta">${vacio("No pudimos mostrar esto", texto, `<button data-hacer="reintentar">Intentar de nuevo</button>`)}</section>`;
}

function pintarMarco() {
  const enlace = ([k, t]) => `<a href="#${k}">${icono(k)}${t}</a>`;
  const demo = enDemo()
    ? `<div class="demo"><span>Demostración con una botica inventada</span><button data-hacer="salir">Volver a la portada</button></div>`
    : "";
  $("#raiz").innerHTML = `${demo}<div id="app"><aside><div>${LOGO}${enBot("Abrir el bot", "claro")}<nav aria-label="Principal">${
    MENU.map(enlace).join("")
  }</nav><button class="salir" data-hacer="salir">${icono("salir")}Salir</button></div></aside>
    <div><div class="movil">${LOGO}${enBot("Abrir el bot")}<button data-hacer="salir" aria-label="Salir">${icono("salir")}</button></div><main tabindex="-1"></main></div>
    <div class="barra" role="navigation" aria-label="Accesos">${MENU.map(enlace).join("")}</div></div>`;
}

function pintarEntrada(mensaje = "") {
  document.title = "RegAlert: tu manual y las alertas de DIGEMID";
  $("#raiz").innerHTML = portada(mensaje, configurada());
}

/** El enlace del bot trae el código ya escrito; la persona solo confirma. */
function pintarIngreso(mensaje = "") {
  document.title = "Entrar | RegAlert";
  const codigo = leerRuta().filtros.codigo ?? $("#codigo")?.value ?? "";
  history.replaceState(null, "", "/#entrar");
  $("#raiz").innerHTML = ingreso(mensaje, codigo, faltaVincular());
  scrollTo(0, 0);
  if (codigo) $("#ingreso button").focus();
}

let relojAviso;
function avisar(texto) {
  $("#aviso").textContent = texto;
  clearTimeout(relojAviso);
  relojAviso = setTimeout(() => ($("#aviso").textContent = ""), 4000);
}

const ACCIONES = {
  entrar: () => (location.hash = "entrar"),
  google: irAGoogle,
  "quitar-google": async () => {
    await quitarGoogle();
    await pintar();
    avisar("Quitamos tu cuenta de Google");
  },
  salir: () => {
    cerrarSesion();
    turno++;
    doc = null;
    history.replaceState(null, "", "/");
    pintarEntrada();
    scrollTo(0, 0);
  },
  demo: () => {
    abrirDemo();
    location.hash === "#inicio" ? pintar() : (location.hash = "inicio");
  },
  recorrido: (b) => {
    document.querySelectorAll("[data-hacer=recorrido]").forEach((x) => x.setAttribute("aria-pressed", x === b));
    $("#recorrido").innerHTML = RECORRIDO[b.dataset.i].vista;
  },
  plan: (b) => {
    document.querySelectorAll("[data-hacer=plan]").forEach((x) => x.setAttribute("aria-pressed", x === b));
    $("#chat-plan").innerHTML = chatDelPlan(PLANES[b.dataset.i]);
  },
  ir: (b) => document.getElementById(b.dataset.a).scrollIntoView(),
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
  const boton = evento.target.closest("[data-hacer]");
  if (!boton) return;
  try {
    await ACCIONES[boton.dataset.hacer](boton);
  } catch (error) {
    error.estado === 401 ? fallo(error) : avisar(error.estado === undefined ? "No se pudo completar. Intenta de nuevo." : error.message);
  }
});
document.addEventListener("submit", async (evento) => {
  evento.preventDefault();
  const boton = evento.target.querySelector("button");
  boton.disabled = true;
  try {
    await entrarConCodigo(evento.target.codigo.value);
    history.replaceState(null, "", "/#inicio");
    await pintar();
  } catch (error) {
    pintarIngreso(error.message);
  }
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
  await volverDeGoogle();
  await pintar();
} catch (error) {
  configurada() ? pintarIngreso(error.message) : pintarEntrada(error.message);
}
