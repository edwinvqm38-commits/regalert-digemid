// Web de RegAlert: muestra lo que ya hay, deja levantar las observaciones de un
// manual y envía al bot de Telegram para subir o pagar.
import { prepararArchivo } from "./archivos.js";
import { aro, envase, HOJA } from "./dibujos.js";
import { enBot, esc, externo, icono, LOGO, marca } from "./piezas.js";
import { PLANES } from "./planes.js";
import { chatDelPlan, ingreso, portada, RECORRIDO } from "./portada.js";
import {
  abrirDemo,
  cambiarArchivo,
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
const ESTADO_OBS = {
  pendiente: ["Pendiente", "Pendientes"],
  por_confirmar: ["Por confirmar", "Por confirmar"],
  levantada: ["Levantada", "Levantadas"],
  no_aplica: ["No aplica", "No aplican"],
};
const OBSERVACIONES_POR_TANDA = 25;

/** Nombre de archivo legible: sin extensión, guiones bajos ni el código largo que agregan algunas webs. */
const titulo = (nombre) =>
  String(nombre ?? "").replace(/\.pdf$/i, "").replace(/[_\s]+/g, " ").replace(/ [0-9a-f]{24,}$/i, "").trim() || nombre;

const cabecera = (titulo, texto = "", acciones = "") =>
  `<div class="cabecera"><div><h1>${esc(titulo)}</h1>${texto ? `<p>${texto}</p>` : ""}</div>${acciones ? `<div class="acciones">${acciones}</div>` : ""}</div>`;
const ficha = (pares) =>
  `<dl>${pares.filter(([, v]) => v).map(([t, v]) => `<div><dt>${esc(t)}</dt><dd>${v}</dd></div>`).join("")}</dl>`;
const vacio = (titulo, texto, accion = "") => `<div class="vacio"><h2>${esc(titulo)}</h2><p>${esc(texto)}</p>${accion}</div>`;

/** Un manual entra por cualquiera de los dos lados y se sigue en ambos. */
const subirPoes = (texto, clase = "", corrige = "") =>
  `<label class="boton ${clase}">${icono("documentos")}<span>${esc(texto)}</span><input class="oculto" type="file" accept="application/pdf,.pdf" data-poes="${esc(corrige)}"></label>`;

function filaDocumento(d) {
  const detalle = [d.paginas && plural(d.paginas, "página", "páginas"), `subido el ${fecha(d.subido)}`].filter(Boolean).join(", ");
  return `<a class="fila" href="#documentos/${esc(d.id)}">${HOJA}<span><b>${esc(titulo(d.nombre))}</b><small>${esc(detalle)}</small></span>${marca(d.estado_texto, TONO_ESTADO[d.estado])}</a>`;
}
const filaAlerta = (a, conTipo = true) =>
  `<a class="fila alta" href="#alertas/${encodeURIComponent(a.clave)}">${envase(a.tipo)}<span><b>${esc(a.titulo)}</b><small>Alerta ${esc(a.clave)}, ${fecha(a.fecha)}</small></span>${conTipo && a.tipo ? marca(a.tipo_texto, TONO_ALERTA[a.tipo]) : ""}</a>`;

// --- Páginas. Cada una recibe la parte de la ruta que sigue y devuelve su HTML. ---

/** Lo que cada documento le pide a su dueño, de lo más a lo menos urgente. */
const TAREAS = {
  error: ["rojo", "Volver a enviar", "No se pudo leer el archivo"],
  cotizado: ["ambar", "Decidir la revisión de", "El análisis inicial está listo"],
  revisado: ["azul", "Levantar las observaciones de", "Revisión terminada"],
};

async function inicio() {
  const [{ documentos }, { alertas, total }] = await Promise.all([pedir("/documentos"), pedir("/alertas")]);
  const contar = (...estados) => documentos.filter((d) => estados.includes(d.estado)).length;
  const esperan = contar("cotizado", "error");
  const revisados = contar("revisado");
  const tareas = Object.keys(TAREAS).flatMap((estado) => documentos.filter((d) => d.estado === estado)).slice(0, 5);
  const primera = tareas[0];
  const encabezado = esperan
    ? `${plural(esperan, "documento espera", "documentos esperan")} tu decisión`
    : documentos.length ? "Tus manuales están al día" : "Empieza con el manual que ya tienes";
  const texto = esperan
    ? `Lo primero: ${titulo(primera.nombre)}`
    : documentos.length ? "No hay decisiones pendientes." : "Sube el PDF aquí o envíalo al bot. El análisis inicial es gratis.";
  const cifras = [
    ["documentos", documentos.length, "Manuales enviados"],
    ["documentos", esperan, "Esperan tu decisión"],
    ["documentos", contar("pendiente_analisis", "confirmado_ia"), "En proceso"],
    ["alertas", total, "Alertas de DIGEMID"],
  ];
  return `<section class="panel"><div><h1>${encabezado}</h1><p>${esc(texto)}</p></div>${
    documentos.length ? aro(revisados, documentos.length, "manuales<br>revisados") : ""
  }<div class="acciones">${
    primera ? `<a class="boton claro" href="#documentos/${esc(primera.id)}">Abrir documento</a>` : ""
  }${subirPoes("Subir un POES", primera ? "velo" : "claro")}</div></section>
  <div class="cifras">${cifras.map(([ruta, n, t]) => `<a href="#${ruta}"><b>${n}</b><small>${t}</small></a>`).join("")}</div>
  <div class="dos"><section class="tarjeta"><header><h2>Qué hacer ahora</h2><a href="#documentos">Ver documentos</a></header>${
    tareas.map((d) => {
      const [tono, accion, motivo] = TAREAS[d.estado];
      return `<a class="fila" href="#documentos/${esc(d.id)}"><span class="cuadro ${tono}">${icono("documentos")}</span><span><b>${accion} ${esc(titulo(d.nombre))}</b><small>${motivo}</small></span>${icono("sigue")}</a>`;
    }).join("") || vacio(documentos.length ? "Nada pendiente" : "Aún no tienes documentos", documentos.length ? "Te avisamos por Telegram cuando termine lo que está en proceso." : "Sube el PDF de tu manual aquí o envíalo al bot.")
  }</section>
    <section class="tarjeta"><header><h2>Últimas alertas</h2><a href="#alertas">Ver todas</a></header>${
    alertas.slice(0, 5).map((a) => filaAlerta(a, false)).join("")
  }</section></div>`;
}

async function documentos(id) {
  if (id) return await documento(id);
  const { documentos: lista } = await pedir("/documentos");
  return cabecera("Documentos", "Sube tu manual aquí o por Telegram: lo ves y lo continúas en los dos. PDF de hasta 15 MB.", subirPoes("Subir un POES", "principal") + enBot("Subir por Telegram", "", "poes")) +
    `<section class="tarjeta">${
      lista.map(filaDocumento).join("") || vacio("Aún no tienes documentos", "Sube el PDF de tu manual aquí o envíalo al bot.")
    }</section>`;
}

const VOLVER = `<a class="volver" href="#documentos">Volver a documentos</a>`;

/** Documento abierto. `abierta` es el índice de la observación desplegada. */
let doc = null;

async function documento(id) {
  const d = await pedir(`/documentos/${encodeURIComponent(id)}`);
  const conRespaldo = d.observaciones.some((o) => o.respaldada);
  const abierto = { d, id, origen: conRespaldo ? "respaldo" : "ia", estado: "pendiente", severidad: "", limite: OBSERVACIONES_POR_TANDA, abierta: -1 };
  const acciones = `<button data-hacer="abrir" data-que="archivo">Abrir mi PDF</button>` +
    (d.informe ? `<button class="principal" data-hacer="abrir" data-que="informe">Abrir el informe</button>` : "") +
    (d.estado === "revisado" ? subirPoes("Subir manual corregido", "", id) : "");
  const datos = `<section class="tarjeta"><header><h2>Datos del documento</h2></header><div class="relleno">${
    ficha([
      ["Estado", marca(d.estado_texto, TONO_ESTADO[d.estado])],
      ["Páginas", d.paginas],
      ["Procedimientos encontrados", d.analisis?.procedimientos],
      ["Texto que se pudo leer", d.analisis?.lectura_pct != null ? `${Math.round(d.analisis.lectura_pct)} %` : ""],
      ["Subido", fecha(d.subido)],
      ["Revisado", d.revisado ? fecha(d.revisado) : ""],
      ["Archivo", titulo(d.nombre) === d.nombre ? "" : esc(d.nombre)],
    ])
  }</div></section>`;
  const orden = avisosDeEstructura(d.analisis);
  const aviso = recienRepetido === id
    ? `<div class="nota azul"><p><b>Es el mismo PDF que ya tenías.</b> No lo analizamos ni lo cobramos otra vez.${
      d.estado === "revisado" ? " Sigue con lo que falta levantar y, cuando corrijas el manual, toca «Subir manual corregido»." : ""
    }</p></div>`
    : "";
  recienRepetido = "";

  if (d.estado !== "revisado") {
    const html = VOLVER + cabecera(titulo(d.nombre), "", acciones) + aviso + (d.igual_a ? "" : versionAnterior(d)) + notaDeEstado(d) + `<div class="dos"><div class="pila">${orden}</div>${datos}</div>`;
    return { html, abierto };
  }
  const informe = d.informe ? "" : `<div class="nota azul"><p>El informe en PDF de esta revisión está en tu chat de Telegram.</p></div>`;
  const sinRevisar = d.sin_revisar
    ? `<div class="nota ambar"><p>${plural(d.sin_revisar, "parte del manual no se pudo revisar", "partes del manual no se pudieron revisar")}. Que no tenga observaciones no significa que esté conforme.</p></div>`
    : "";
  const html = VOLVER + cabecera(titulo(d.nombre), "Revisión asistida por IA. El Director Técnico confirma cada observación antes de aplicarla.", acciones) +
    aviso + versionAnterior(d) + informe + sinRevisar + `<div id="observaciones"></div><div class="dos seccion"><div class="pila">${orden}</div>${datos}</div>`;
  return { html, abierto };
}

const enlaceDocumento = (a) => `<a href="#documentos/${esc(a.id)}">${esc(titulo(a.nombre))}</a>`;

/** Qué pasó con lo observado en la versión anterior del mismo manual. */
function versionAnterior(d) {
  const a = d.anterior;
  if (!a) return "";
  if (!d.resueltas) {
    return `<div class="nota"><p>Es una versión nueva de ${enlaceDocumento(a)}, revisado el ${fecha(a.revisado)}${
      a.pendientes ? `, donde ${a.pendientes === 1 ? "queda" : "quedan"} ${plural(a.pendientes, "observación", "observaciones")} sin marcar como ${a.pendientes === 1 ? "levantada" : "levantadas"}` : ""
    }.</p></div>`;
  }
  const cuantas = (...tipos) => d.observaciones.filter((o) => tipos.includes(o.comparacion)).length;
  return `<section class="tarjeta version"><header><h2>Cambios frente a la versión anterior</h2></header><div class="relleno"><p>Comparado con ${enlaceDocumento(a)}, revisado el ${fecha(a.revisado)}.</p><div class="cambios"><span class="verde"><b>${d.resueltas.length}</b>ya no aparecen</span><span class="ambar"><b>${cuantas("sigue", "reaparece")}</b>siguen</span><span class="azul"><b>${cuantas("nueva")}</b>nuevas</span></div>${
    d.resueltas.length ? `<details><summary>Ver las que ya no aparecen</summary><ul>${d.resueltas.map((r) => `<li>${esc(r)}</li>`).join("")}</ul></details>` : ""
  }</div></section>`;
}

function notaDeEstado(d) {
  if (d.igual_a) {
    const a = d.anterior;
    return `<div class="nota azul"><p><b>Tiene el mismo contenido que un manual que ya tenías.</b> No lo analizamos ni lo cobramos otra vez.${
      a?.pendientes ? ` En ese manual ${a.pendientes === 1 ? "falta" : "faltan"} ${plural(a.pendientes, "observación", "observaciones")} por levantar.` : ""
    }</p>${a ? `<a class="boton principal" href="#documentos/${esc(a.id)}">Ir a ${esc(titulo(a.nombre))}</a>` : ""}</div>`;
  }
  if (d.estado === "cotizado" && d.revisable && !d.pago_en_verificacion) return pagoDeRevision(d);
  const textos = {
    pendiente_analisis: ["azul", "Estamos leyendo tu documento. Suele tardar unos minutos. El resultado aparecerá aquí y en tu chat de Telegram."],
    cotizado: d.pago_en_verificacion
      ? ["azul", "Recibimos tu pago. Cuando lo verifiquemos empieza la revisión y tus observaciones aparecerán en esta página."]
      : ["ambar", "En este análisis no reconocimos los procedimientos de tu manual, así que no te cobraremos la revisión. Sube el PDF otra vez: el análisis inicial es gratis."],
    confirmado_ia: ["azul", "La revisión está en curso. Cuando termine te avisamos por Telegram y tus observaciones aparecerán en esta página."],
    cancelado: ["", "Cancelaste la revisión de este documento."],
    error: ["rojo", "No pudimos procesar este archivo. Vuelve a subirlo; si es un escaneo, prueba con uno más nítido."],
  };
  const [tono, texto] = textos[d.estado] ?? ["azul", "El documento está en proceso."];
  const reenviar = d.estado === "error" || (d.estado === "cotizado" && !d.pago_en_verificacion);
  return `<div class="nota ${tono}"><p>${esc(texto)}</p>${reenviar ? `<div class="acciones">${subirPoes("Subir el PDF otra vez")}${enBot("Enviarlo por Telegram", "", "poes")}</div>` : ""}</div>`;
}

const pagoDeRevision = (d) =>
  `<section class="tarjeta pago"><div>${
    d.pago_rechazado ? `<div class="nota rojo"><p>No pudimos verificar tu pago anterior. Revisa el número de operación y envíalo otra vez.</p></div>` : ""
  }<h2>Revisión completa${d.precio ? `: ${soles(d.precio)}` : ""}</h2><p>Pago único por este documento. Comparamos cada procedimiento con las normas y te damos la lista de lo que debes corregir.</p>${
    d.yape ? "" : enBot(d.precio ? `Pagar ${soles(d.precio)} en Telegram` : "Pagar en Telegram", "principal", `poes_${d.id}`)
  }</div><ol>${
    d.yape
      ? `<li>Yapea <b>${soles(d.precio)}</b> a este número:<div class="yape"><b>${esc(d.yape.numero)}</b><button data-hacer="copiar-yape">Copiar</button>${d.yape.titular ? `<small>A nombre de ${esc(d.yape.titular)}</small>` : ""}</div></li>
      <li><label for="operacion">Escribe el número de operación que te muestra Yape:</label><form id="pago"><input id="operacion" name="operacion" inputmode="numeric" autocomplete="off" maxlength="30" placeholder="000123456" required><button class="principal">Enviar pago</button></form></li>`
      : "<li>El bot te da el número de Yape y el monto.</li><li>Paga y envíale el número de operación.</li>"
  }<li>Verificamos el pago y empieza la revisión.</li><li>Tus observaciones aparecen aquí para levantarlas una por una.</li></ol>${
    d.yape ? enBot("Prefiero pagar en Telegram", "", `poes_${d.id}`) : ""
  }</section>`;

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

const delOrigen = () => doc.d.observaciones.filter((o) => o.respaldada === (doc.origen === "respaldo"));
const observacionesVisibles = () =>
  delOrigen().filter((o) => (!doc.estado || o.estado === doc.estado) && (!doc.severidad || o.severidad === doc.severidad));
const buscarObservacion = (i) => doc.d.observaciones.find((o) => o.i === i);

function pintarObservaciones() {
  const caja = $("#observaciones");
  if (!caja) return;
  const todas = doc.d.observaciones;
  if (!todas.length) {
    caja.innerHTML = `<section class="tarjeta">${vacio("Sin observaciones", "La revisión no encontró observaciones en las partes que pudo leer.")}</section>`;
    return;
  }
  const grupo = delOrigen();
  const cuantas = (estado) => grupo.filter((o) => o.estado === estado).length;
  const filtro = (valor, texto, n) =>
    `<button class="filtro" data-hacer="filtrar" data-valor="${valor}" aria-pressed="${doc.estado === valor}">${texto} <b>${n}</b></button>`;
  const opcion = (valor, texto, actual) => `<option value="${valor}" ${valor === actual ? "selected" : ""}>${texto}</option>`;
  const respaldadas = todas.filter((o) => o.respaldada).length;
  const visibles = observacionesVisibles();
  const mostradas = visibles.slice(0, doc.limite);
  const porHacer = grupo.length - cuantas("no_aplica");
  const listas = cuantas("levantada");
  caja.innerHTML = `<section class="avance"><div><h2>${
    porHacer && listas === porHacer ? "Levantaste todas las observaciones" : `${listas} de ${plural(porHacer, "observación levantada", "observaciones levantadas")}`
  }</h2><progress max="${porHacer || 1}" value="${listas}" aria-label="Observaciones levantadas"></progress></div>${
    cuantas("pendiente") ? `<button class="principal" data-hacer="siguiente">${listas ? "Seguir con la siguiente" : "Empezar por la primera"}</button>` : ""
  }</section>
    <div class="estados" role="group" aria-label="Filtrar por estado">${
    Object.entries(ESTADO_OBS).map(([k, [, varias]]) => filtro(k, varias, cuantas(k))).join("")
  }${filtro("", "Todas", grupo.length)}</div>
    <div class="herramientas"><select id="origen" aria-label="Respaldo">${
    opcion("respaldo", `Con respaldo de la norma (${respaldadas})`, doc.origen) + opcion("ia", `Sugerencias de la IA (${todas.length - respaldadas})`, doc.origen)
  }</select><select id="severidad" aria-label="Prioridad">${
    opcion("", "Todas las prioridades", doc.severidad) + Object.entries(SEVERIDAD).map(([k, [t]]) => opcion(k, `Prioridad ${t.toLowerCase()}`, doc.severidad)).join("")
  }</select></div>
    <div class="revision"><div><section class="tarjeta tareas"><div class="titulos" aria-hidden="true"><span>Prioridad</span><span>Observación</span><span>Estado</span></div>${
    mostradas.map(observacion).join("") || vacio("Nada con este filtro", "Prueba con otro estado, otra prioridad o el otro grupo.")
  }</section>${
    visibles.length > mostradas.length ? `<div class="paginas"><small>${mostradas.length} de ${visibles.length}</small><button data-hacer="mas">Mostrar más</button></div>` : ""
  }</div>${mesa()}</div>`;
  cargarPagina();
}

function observacion(o) {
  const [nombre, tono, plazo] = SEVERIDAD[o.severidad];
  const abierta = o.i === doc.abierta;
  const archivos = sustentosDe(o.i).length;
  const cambio = { nueva: "nueva en esta versión", sigue: "ya estaba en la versión anterior", reaparece: "la marcaste como levantada y sigue apareciendo" }[o.comparacion];
  const lugar = [o.procedimiento, o.pagina && `página ${o.pagina}`, archivos && plural(archivos, "archivo de sustento", "archivos de sustento"), cambio].filter(Boolean).join(", ");
  const norma = [o.norma, o.articulo].filter(Boolean).join(", ");
  const detalle = !abierta ? "" : `<div class="detalle">${
    ficha([
      ["Qué hacer", o.accion && esc(o.accion)],
      ["Norma", norma && esc(norma)],
      ["Lo que dice la norma", o.cita && `<q>${esc(o.cita)}</q>`],
      ["Lo que dice tu manual", (o.texto_actual || o.en_manual) && esc(o.texto_actual || o.en_manual)],
      ["Texto propuesto", o.texto_propuesto && `<div class="propuesto"><p>${esc(o.texto_propuesto)}</p><button data-hacer="copiar">Copiar texto</button></div>`],
      ["Evidencia que debes tener", o.evidencia.length && `<ul>${o.evidencia.map((e) => `<li>${esc(e)}</li>`).join("")}</ul>`],
      ["Plazo sugerido", plazo],
    ])
  }${o.pagina ? mesa() : ""}${sustento(o.i)}${
    o.estado === "levantada" ? "" : `<button class="principal" data-hacer="levantar">Marcar levantada y seguir</button>`
  }</div>`;
  return `<div class="obs ${abierta ? "abierta" : ""}">${marca(nombre, tono)}<button data-hacer="observacion" data-i="${o.i}" aria-expanded="${abierta}">${esc(o.descripcion)}<small>${esc(lugar)}</small></button><select class="${o.estado}" data-estado="${o.i}" aria-label="Estado de: ${esc(o.descripcion)}">${
    Object.entries(ESTADO_OBS).map(([k, [t]]) => `<option value="${k}" ${k === o.estado ? "selected" : ""}>${t}</option>`).join("")
  }</select>${detalle}</div>`;
}

const sustentosDe = (i) => doc.d.sustentos.filter((s) => s.observacion === i);
const sustento = (i) =>
  `<div class="sustento"><h3>Tu sustento</h3>${
    sustentosDe(i).map((s) =>
      `<div>${icono("clip")}<span>${esc(s.nombre)}<small>Subido el ${fecha(s.subido)}</small></span><button data-hacer="abrir" data-que="sustentos/${esc(s.id)}">Abrir</button><button data-hacer="quitar-sustento" data-id="${esc(s.id)}" aria-label="Quitar ${esc(s.nombre)}">Quitar</button></div>`
    ).join("")
  }<label class="boton">${icono("clip")}<span>Subir PDF o foto</span><input class="oculto" type="file" accept="application/pdf,image/*" multiple data-sustento="${i}"></label><small>Hasta 5 archivos de 10 MB. Que la hoja salga completa, derecha y con buena luz. Tapa los datos de pacientes.</small></div>`;

/** Documento al que se llegó por subir un PDF que ya estaba. */
let recienRepetido = "";

async function subirDocumento(campo) {
  const [pdf] = campo.files;
  const texto = campo.previousElementSibling;
  const antes = texto.textContent;
  try {
    if (pdf.size > 15 * 1024 * 1024) throw Object.assign(new Error("El PDF pesa más de 15 MB. Sube uno más liviano."), { estado: 0 });
    campo.disabled = true;
    texto.textContent = "Subiendo…";
    const { id, repetido } = await cambiarArchivo("POST", `/documentos?${new URLSearchParams({ nombre: pdf.name, corrige: campo.dataset.poes })}`, pdf);
    recienRepetido = repetido ? id : "";
    // Si la persona ya abrió otra página, no se la quita de enfrente.
    if (campo.isConnected) location.hash === `#documentos/${id}` ? pintar() : (location.hash = `documentos/${id}`);
    avisar(repetido ? "Ya tenías este manual" : "Recibimos tu manual");
  } finally {
    campo.disabled = false;
    campo.value = "";
    texto.textContent = antes;
  }
}

async function subirSustentos(campo) {
  const { d, id } = doc;
  const i = Number(campo.dataset.sustento);
  const elegidos = [...campo.files];
  campo.disabled = true;
  try {
    for (const [n, elegido] of elegidos.entries()) {
      campo.previousElementSibling.textContent = elegidos.length > 1 ? `Subiendo ${n + 1} de ${elegidos.length}…` : "Subiendo…";
      const { archivo, nombre } = await prepararArchivo(elegido).catch((error) => {
        throw Object.assign(error, { estado: 0 });
      });
      d.sustentos.push(await cambiarArchivo("POST", `/documentos/${encodeURIComponent(id)}/sustentos?${new URLSearchParams({ observacion: i, nombre })}`, archivo));
    }
    avisar(plural(elegidos.length, "archivo guardado", "archivos guardados"));
  } finally {
    if (doc?.d === d) pintarObservaciones();
  }
}

/** Los cambios se guardan de uno en uno, en orden: dos toques seguidos no se pisan. */
let guardando = Promise.resolve();
function guardarEstado(i, estado) {
  const { id, d } = doc;
  const o = buscarObservacion(i);
  // Lo último que confirmó el servidor: si falla, se vuelve a eso y no a otro cambio sin guardar.
  o.guardado ??= o.estado;
  o.estado = estado;
  const envio = guardando.then(() => pedir(`/documentos/${encodeURIComponent(id)}/avance`, { observacion: i, estado }))
    .then(() => (o.guardado = estado));
  guardando = envio.catch(() => {});
  return envio.catch((error) => {
    if (o.estado === estado) o.estado = o.guardado;
    if (doc?.d === d) pintarObservaciones();
    throw error;
  });
}

function abrirObservacion(i) {
  doc.abierta = i;
  pintarObservaciones();
  const boton = $(`[data-i="${i}"]`);
  boton?.focus({ preventScroll: true });
  boton?.closest(".obs").scrollIntoView({ block: "start" });
}

/** Abre la primera pendiente que sigue en la lista, o cierra si ya no quedan. */
function abrirSiguiente() {
  Object.assign(doc, { estado: "pendiente", limite: OBSERVACIONES_POR_TANDA });
  if (!observacionesVisibles().length) doc.severidad = "";
  const [o] = observacionesVisibles();
  o ? abrirObservacion(o.i) : (doc.abierta = -1, pintarObservaciones());
}

const mesa = () =>
  `<div class="mesa"><div><span>Tu manual</span><span class="numero"></span></div><div class="hoja" tabindex="0" aria-label="Texto de la página">Elige una observación para ver la página de tu manual.</div></div>`;

async function cargarPagina() {
  const o = buscarObservacion(doc.abierta);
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
    const pagina = await PAGINAS[nombre](parte, filtros);
    // Una respuesta que llega tarde no debe cambiar el documento sobre el que actúan los botones.
    if (mio !== turno) return;
    doc = pagina.abierto ?? null;
    const cursor = $("#buscar")?.selectionStart;
    const escrito = $("#buscar")?.value;
    main.innerHTML = pagina.html ?? pagina;
    if (doc) pintarObservaciones();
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
    if (doc) destino = `documentos/${doc.id}`;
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

/** Página que se abre al entrar. */
let destino = "inicio";

/** El enlace del bot trae el código ya escrito; la persona solo confirma. */
function pintarIngreso(mensaje = "") {
  document.title = "Entrar | RegAlert";
  const { filtros } = leerRuta();
  const codigo = filtros.codigo ?? $("#codigo")?.value ?? "";
  // Desde un mensaje del bot se entra directo a ese documento.
  if (/^[0-9a-f-]{36}$/.test(filtros.poes ?? "")) destino = `documentos/${filtros.poes}`;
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
    Object.assign(doc, { estado: b.dataset.valor, limite: OBSERVACIONES_POR_TANDA, abierta: -1 });
    pintarObservaciones();
    $(`[data-valor="${b.dataset.valor}"]`)?.focus({ preventScroll: true });
  },
  mas: () => {
    doc.limite += OBSERVACIONES_POR_TANDA;
    pintarObservaciones();
  },
  observacion: (b) => {
    const i = Number(b.dataset.i);
    if (doc.abierta !== i) return abrirObservacion(i);
    doc.abierta = -1;
    pintarObservaciones();
    $(`[data-i="${i}"]`)?.focus({ preventScroll: true });
  },
  siguiente: abrirSiguiente,
  levantar: async () => {
    const guardado = guardarEstado(doc.abierta, "levantada");
    abrirSiguiente();
    await guardado;
    avisar("Marcada como levantada");
  },
  "quitar-sustento": async (b) => {
    if (!confirm("¿Quitar este archivo? Se borrará de RegAlert.")) return;
    const { d, id } = doc;
    b.disabled = true;
    try {
      await cambiarArchivo("DELETE", `/documentos/${encodeURIComponent(id)}/sustentos/${b.dataset.id}`);
      d.sustentos = d.sustentos.filter((s) => s.id !== b.dataset.id);
      avisar("Archivo quitado");
    } finally {
      if (doc?.d === d) pintarObservaciones();
    }
  },
  "copiar-yape": async () => {
    await navigator.clipboard.writeText(doc.d.yape.numero.replace(/\s/g, ""));
    avisar("Número copiado");
  },
  copiar: async () => {
    await navigator.clipboard.writeText(buscarObservacion(doc.abierta).texto_propuesto);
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

async function intentar(accion) {
  try {
    await accion();
  } catch (error) {
    error.estado === 401 ? fallo(error) : avisar(error.estado === undefined ? "No se pudo completar. Intenta de nuevo." : error.message);
  }
}
document.addEventListener("click", ({ target }) => {
  const boton = target.closest("[data-hacer]");
  if (boton) intentar(() => ACCIONES[boton.dataset.hacer](boton));
});
document.addEventListener("submit", async (evento) => {
  evento.preventDefault();
  const boton = evento.target.querySelector("button");
  boton.disabled = true;
  if (evento.target.id === "pago") {
    await intentar(async () => {
      await pedir(`/documentos/${encodeURIComponent(doc.id)}/pago`, { operacion: evento.target.operacion.value });
      await pintar();
      avisar("Recibimos tu pago");
    });
    boton.disabled = false;
    return;
  }
  try {
    await entrarConCodigo(evento.target.codigo.value);
    history.replaceState(null, "", `/#${destino}`);
    destino = "inicio";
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
  if (target.dataset.poes !== undefined && target.files.length) intentar(() => subirDocumento(target));
  if (target.dataset.sustento && target.files.length) intentar(() => subirSustentos(target));
  if (target.dataset.estado) {
    intentar(async () => {
      const guardado = guardarEstado(Number(target.dataset.estado), target.value);
      if (!observacionesVisibles().some((o) => o.i === doc.abierta)) doc.abierta = -1;
      pintarObservaciones();
      await guardado;
      avisar(`Guardado: ${ESTADO_OBS[target.value][0].toLowerCase()}`);
    });
  }
  if (target.id === "severidad" || target.id === "origen") {
    Object.assign(doc, { [target.id]: target.value, limite: OBSERVACIONES_POR_TANDA, abierta: -1 });
    pintarObservaciones();
  }
});
addEventListener("hashchange", pintar);
// El documento muestra el análisis, el pago o la revisión sin tener que recargar:
// al volver de Telegram y, si la página está a la vista, cada 20 segundos.
async function actualizarEstado() {
  if (document.hidden || !doc || !["pendiente_analisis", "cotizado", "confirmado_ia"].includes(doc.d.estado)) return;
  const actual = doc;
  const nuevo = await pedir(`/documentos/${encodeURIComponent(doc.id)}`).catch(() => null);
  const cambio = nuevo && (nuevo.estado !== actual.d.estado || nuevo.pago_en_verificacion !== actual.d.pago_en_verificacion);
  if (cambio && doc === actual) pintar();
}
document.addEventListener("visibilitychange", actualizarEstado);
setInterval(actualizarEstado, 20000);

try {
  await volverDeGoogle();
  await pintar();
} catch (error) {
  configurada() ? pintarIngreso(error.message) : pintarEntrada(error.message);
}
