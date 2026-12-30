// Web de RegAlert: muestra lo que ya hay, deja levantar las observaciones de un
// manual y envía al bot de Telegram para subir o pagar.
import { accionesPanel, capturaDelPanel, darPlan, panel } from "./admin.js";
import { prepararArchivo } from "./archivos.js";
import { botonCaptura, prepararCaptura, subirCaptura } from "./capturas.js";
import { manualEnWord, patronDe } from "./exportar.js";
import { aro, envase, HOJA } from "./dibujos.js";
import { enBot, esc, externo, icono, LOGO, marca } from "./piezas.js";
import { cerrarPanel, panelAbierto } from "./llave.js";
import { PLANES, RECARGA } from "./planes.js";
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

const momento = (valor) =>
  new Date(valor).toLocaleString("es-PE", { day: "numeric", month: "short", hour: "numeric", minute: "2-digit", timeZone: "America/Lima" });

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

/** Avance de un manual revisado, para las listas. */
const medidor = (a) =>
  `<span class="medidor"><small>${a ? `${a.levantadas} de ${a.total} levantadas` : "Sin empezar"}</small><progress max="${a?.total || 1}" value="${a?.levantadas ?? 0}" aria-label="Observaciones levantadas"></progress></span>`;

function filaDocumento(d) {
  const detalle = [d.paginas && plural(d.paginas, "página", "páginas"), `subido el ${fecha(d.subido)}`].filter(Boolean).join(", ");
  return `<a class="fila" href="#documentos/${esc(d.id)}">${HOJA}<span><b>${esc(titulo(d.nombre))}</b><small>${esc(detalle)}</small></span>${
    d.estado === "revisado" && !d.igual_a ? medidor(d.avance) : ""
  }${marca(d.estado_texto, TONO_ESTADO[d.estado])}</a>`;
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

/** Lo más urgente de la cuenta: el plan que vence, el que venció o los datos que faltan. */
function avisoDeCuenta(c) {
  if (c.pagos.some((p) => p.estado === "pendiente")) return "";
  const nota = (tono, texto, ruta, boton) => `<div class="nota ${tono} con-boton"><p>${esc(texto)}</p><a class="boton" href="#${ruta}">${boton}</a></div>`;
  const quedan = diasQueQuedan(c);
  if (quedan !== null && quedan <= 5) {
    return nota("ambar", `Tu plan ${c.plan} vence ${quedan ? `en ${plural(quedan, "día", "días")}` : "hoy"}. Si renuevas ahora, los días se suman.`, `pagar/${c.plan_clave}`, "Renovar");
  }
  if (c.plan_vencido) return nota("rojo", `Tu plan venció el ${fecha(c.vencio)}. Tus alertas siguen llegando gratis.`, `pagar/${c.plan_vencido}`, "Renovar");
  return c.perfil.botica ? "" : nota("azul", "Completa los datos de tu botica. Saldrán en tu manual corregido.", "cuenta", "Completar");
}

async function inicio() {
  const [{ documentos }, { alertas, total }, c] = await Promise.all([pedir("/documentos"), pedir("/alertas"), pedir("/cuenta")]);
  const contar = (...estados) => documentos.filter((d) => estados.includes(d.estado)).length;
  const esperan = contar("cotizado", "error");
  const revisados = contar("revisado");
  const tareas = Object.keys(TAREAS).flatMap((estado) => documentos.filter((d) => d.estado === estado)).slice(0, 5);
  const primera = tareas[0];
  const enCurso = documentos.filter((d) => d.estado === "revisado" && !d.igual_a).slice(0, 3);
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
  ${avisoDeCuenta(c)}<div class="cifras">${cifras.map(([ruta, n, t]) => `<a href="#${ruta}"><b>${n}</b><small>${t}</small></a>`).join("")}</div>
  <div class="dos"><section class="tarjeta"><header><h2>Qué hacer ahora</h2><a href="#documentos">Ver documentos</a></header>${
    tareas.map((d) => {
      const [tono, accion, motivo] = TAREAS[d.estado];
      return `<a class="fila" href="#documentos/${esc(d.id)}"><span class="cuadro ${tono}">${icono("documentos")}</span><span><b>${accion} ${esc(titulo(d.nombre))}</b><small>${motivo}</small></span>${icono("sigue")}</a>`;
    }).join("") || vacio(documentos.length ? "Nada pendiente" : "Aún no tienes documentos", documentos.length ? "Te avisamos por Telegram cuando termine lo que está en proceso." : "Sube el PDF de tu manual aquí o envíalo al bot.")
  }</section>
    <div class="pila">${
    enCurso.length
      ? `<section class="tarjeta"><header><h2>Estado de tus POES</h2></header>${
        enCurso.map((d) => `<a class="fila" href="#documentos/${esc(d.id)}"><span class="estado-poes"><b>${esc(titulo(d.nombre))}</b><small>Revisado el ${fecha(d.revisado)}</small>${medidor(d.avance)}</span>${icono("sigue")}</a>`).join("")
      }</section>`
      : ""
  }<section class="tarjeta"><header><h2>Últimas alertas</h2><a href="#alertas">Ver todas</a></header>${
    alertas.slice(0, 5).map((a) => filaAlerta(a, false)).join("")
  }</section></div></div>`;
}

async function documentos(id) {
  if (id) return await documento(id);
  const { documentos: lista } = await pedir("/documentos");
  return cabecera("Documentos", "Sube tu manual aquí o por Telegram: lo ves y lo continúas en los dos. PDF de hasta 15 MB.", subirPoes("Subir un POES", "principal") + enBot("Subir por Telegram", "", "poes")) +
    `<div class="dos"><section class="tarjeta">${
      lista.map(filaDocumento).join("") || vacio("Aún no tienes documentos", "Sube el PDF de tu manual aquí o envíalo al bot.")
    }</section><section class="tarjeta"><header><h2>Cómo se pone en regla</h2></header><ol class="ruta"><li><b>Sube el PDF</b>El análisis inicial es gratis y te dice el precio.</li><li><b>Paga la revisión</b>Comparamos cada procedimiento con las normas.</li><li><b>Corrige con ayuda</b>Aceptas o ajustas el texto propuesto y subes tu sustento.</li><li><b>Descarga el corregido</b>Un Word con los cambios resaltados y su registro.</li><li><b>Vuelve a subirlo</b>Vemos qué se resolvió y qué falta.</li></ol></section></div>`;
}

const VOLVER = `<a class="volver" href="#documentos">Volver a documentos</a>`;

/** Documento abierto. `abierta` es el índice de la observación desplegada. */
let doc = null;

const accionesDe = (d, id) =>
  `<button data-hacer="abrir" data-que="archivo">Abrir mi PDF</button>` +
  (d.informe ? `<button data-hacer="abrir" data-que="informe">Abrir el informe</button>` : "") +
  (d.estado === "revisado" ? subirPoes("Subir manual corregido", "", id) : "");

async function documento(id) {
  const d = await pedir(`/documentos/${encodeURIComponent(id)}`);
  const conRespaldo = d.observaciones.some((o) => o.respaldada);
  const abierto = { d, id, origen: conRespaldo ? "respaldo" : "ia", estado: "pendiente", severidad: "", agrupar: "procedimiento", abierta: -1, enPantalla: false, grupos: new Map(), paginas: new Map(), marcadas: new Set(), borradores: new Map() };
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
    const html = VOLVER + cabecera(titulo(d.nombre), "", accionesDe(d, id)) + aviso + (d.igual_a ? "" : versionAnterior(d)) + notaDeEstado(d) + `<div class="dos"><div class="pila">${orden}</div>${datos}</div>`;
    return { html, abierto };
  }
  const informe = d.informe ? "" : `<div class="nota azul"><p>El informe en PDF de esta revisión está en tu chat de Telegram.</p></div>`;
  const sinRevisar = d.sin_revisar
    ? `<div class="nota ambar"><p>${plural(d.sin_revisar, "parte del manual no se pudo revisar", "partes del manual no se pudieron revisar")}. Que no tenga observaciones no significa que esté conforme.</p></div>`
    : "";
  // En pantalla queda solo lo que se usa para corregir; lo demás se abre con «Más».
  const html = `${aviso}<div id="observaciones"></div><dialog id="detalle" aria-label="Datos del documento"><header><h2>Datos del documento</h2><button data-hacer="cerrar-detalle">Cerrar</button></header><div>${versionAnterior(d)}${sinRevisar}${informe}<div class="nota"><p>Revisión asistida por IA. El Director Técnico confirma cada observación antes de aplicarla.</p></div><div class="pila">${datos}${orden}</div></div></dialog>`;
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

/** Los dos pasos de un pago. `concepto` dice qué plan es; en un documento no hace falta. */
const pasosYape = (yape, monto, ruta, concepto = "") =>
  `<li>Yapea <b>${soles(monto)}</b> a este número:<div class="yape"><b>${esc(yape.numero)}</b><button data-hacer="copiar-yape" data-numero="${esc(yape.numero.replace(/\s/g, ""))}">Copiar</button>${yape.titular ? `<small>A nombre de ${esc(yape.titular)}</small>` : ""}</div></li>
  <li><label for="operacion">Escribe el número de operación que te muestra Yape:</label><form id="pago" data-ruta="${esc(ruta)}" data-concepto="${esc(concepto)}"><input id="operacion" name="operacion" inputmode="numeric" autocomplete="off" maxlength="30" placeholder="000123456" required><label class="captura">Captura de tu Yape (opcional, ayuda a verificar antes)<input type="file" name="captura" accept="image/*"></label><button class="principal">Enviar pago</button></form></li>`;

const pagoDeRevision = (d) =>
  `<section class="tarjeta pago"><div>${
    d.pago_rechazado ? `<div class="nota rojo"><p>No pudimos verificar tu pago anterior. Revisa el número de operación y envíalo otra vez.</p></div>` : ""
  }<h2>Revisión completa${d.precio ? `: ${soles(d.precio)}` : ""}</h2><p>Pago único por este documento. Comparamos cada procedimiento con las normas y te damos la lista de lo que debes corregir.</p>${
    d.yape ? "" : enBot(d.precio ? `Pagar ${soles(d.precio)} en Telegram` : "Pagar en Telegram", "principal", `poes_${d.id}`)
  }</div><ol>${
    d.yape
      ? pasosYape(d.yape, d.precio, `/documentos/${d.id}/pago`)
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
/** "ajena" no es un estado: son las pendientes cuya norma regula otros establecimientos. */
const pasaEstado = (o) => !doc.estado || (doc.estado === "ajena" ? o.norma_ajena && o.estado === "pendiente" : o.estado === doc.estado);
const observacionesVisibles = () => delOrigen().filter((o) => pasaEstado(o) && (!doc.severidad || o.severidad === doc.severidad));
const buscarObservacion = (i) => doc.d.observaciones.find((o) => o.i === i);
const nombreGrupo = (o) =>
  ({ procedimiento: o.procedimiento ?? "Todo el manual", norma: o.norma ?? "Sin norma citada", severidad: `Prioridad ${SEVERIDAD[o.severidad][0].toLowerCase()}` })[doc.agrupar];

const juntar = (lista, clave) => lista.reduce((mapa, o) => mapa.set(clave(o), [...(mapa.get(clave(o)) ?? []), o]), new Map());

const primeraPagina = (lista) => Math.min(...lista.map((o) => o.pagina ?? 1e6));

/** Visibles, juntas por procedimiento, norma o prioridad. Es también el orden de «siguiente». */
function grupos() {
  const lista = [...juntar(observacionesVisibles(), nombreGrupo)];
  return doc.agrupar === "procedimiento" ? lista.sort(([a, x], [b, y]) => primeraPagina(x) - primeraPagina(y) || a.localeCompare(b, "es", { numeric: true })) : lista;
}
const enOrden = () => grupos().flatMap(([, lista]) => lista);
const pantallaAncha = matchMedia("(min-width: 1081px)");

function pintarObservaciones() {
  const caja = $("#observaciones");
  if (!caja) return;
  if (!doc.d.observaciones.length) {
    caja.innerHTML = tablero() + `<section class="tarjeta">${vacio("Sin observaciones", "La revisión no encontró observaciones en las partes que pudo leer.")}</section>`;
    return;
  }
  const antes = $(".grupos")?.scrollTop ?? 0;
  caja.innerHTML = tablero() + `<div class="taller">${listaObservaciones()}<section class="tarjeta arreglo ${doc.enPantalla ? "encima" : ""}" tabindex="-1" aria-label="Observación abierta"></section></div>`;
  $(".grupos").scrollTop = antes;
  pintarArreglo();
}

/** Barra del documento abierto: qué manual es, cuánto falta y qué se puede hacer con él. */
function tablero() {
  const { d } = doc;
  const cuentan = delOrigen().filter((o) => o.estado !== "no_aplica");
  const listas = cuentan.filter((o) => o.estado === "levantada").length;
  const terminado = cuentan.length > 0 && listas === cuentan.length;
  const nombre = esc(titulo(d.nombre));
  const prioridades = Object.entries(SEVERIDAD).map(([k, [texto, tono]]) => {
    const suyas = cuentan.filter((o) => o.severidad === k);
    const hechas = suyas.filter((o) => o.estado === "levantada").length;
    return suyas.length ? `<button data-hacer="prioridad" data-valor="${k}" aria-pressed="${doc.severidad === k}" aria-label="Prioridad ${texto.toLowerCase()}: ${hechas} de ${suyas.length} levantadas"><i class="punto ${tono}"></i>${texto} <b>${hechas}/${suyas.length}</b></button>` : "";
  }).join("");
  return `<section class="tablero"><a class="boton redondo atras" href="#documentos" aria-label="Volver a documentos">${icono("sigue")}</a><div class="poes"><h1 title="${nombre}">${nombre}</h1>${
    cuentan.length
      ? `<div><progress class="${terminado ? "verde" : ""}" max="${cuentan.length}" value="${listas}" aria-hidden="true"></progress><small>${terminado ? "Todas las observaciones levantadas" : `En corrección: ${listas} de ${plural(cuentan.length, "levantada", "levantadas")}`}</small></div>`
      : ""
  }</div><div class="prioridades" role="group" aria-label="Ver una sola prioridad">${prioridades}${
    d.sin_revisar ? `<button class="ambar" data-hacer="detalle">${plural(d.sin_revisar, "parte sin revisar", "partes sin revisar")}</button>` : ""
  }</div><div class="acciones">${
    d.observaciones.length ? `<button class="principal" data-hacer="exportar">${icono("bajar")}${terminado ? "Descargar corregido" : "Borrador en Word"}</button>` : ""
  }<details class="mas"><summary class="boton">Más</summary><div>${accionesDe(d, doc.id)}<button data-hacer="detalle">${d.resueltas ? "Ver cambios y datos" : "Ver datos del documento"}</button></div></details></div></section>`;
}

/** Un solo selector para el estado y el respaldo, y otro para agrupar. */
function filtros() {
  const opcion = (valor, texto, actual) => `<option value="${valor}" ${valor === actual ? "selected" : ""}>${texto}</option>`;
  const estados = (origen, prefijo) => {
    const suyas = doc.d.observaciones.filter((o) => o.respaldada === (origen === "respaldo"));
    if (!suyas.length) return "";
    const actual = `${doc.origen}:${doc.estado}`;
    const una = (estado, texto, n) => opcion(`${origen}:${estado}`, `${prefijo ? prefijo + texto.toLowerCase() : texto} (${n})`, actual);
    const ajenas = suyas.filter((o) => o.norma_ajena && o.estado === "pendiente").length;
    return `<optgroup label="${origen === "respaldo" ? "Con respaldo de la norma" : "Sugerencias de la IA"}">${
      Object.entries(ESTADO_OBS).map(([k, [, varias]]) => una(k, varias, suyas.filter((o) => o.estado === k).length)).join("")
    }${una("", "Todas", suyas.length)}${ajenas || actual === `${origen}:ajena` ? una("ajena", "Norma por comprobar", ajenas) : ""}</optgroup>`;
  };
  return `<div class="vista"><select data-vista="estado" aria-label="Qué observaciones ver">${estados("respaldo", "")}${estados("ia", "IA: ")}</select><select data-vista="agrupar" aria-label="Agrupar">${
    opcion("procedimiento", "Por procedimiento", doc.agrupar) + opcion("norma", "Por norma", doc.agrupar) + opcion("severidad", "Por prioridad", doc.agrupar)
  }</select></div>`;
}
const NOTA_AJENA = `<div class="nota ambar"><p>Estas normas regulan laboratorios, hospitales u otras actividades. Es probable que no le toquen a una botica. Confírmalo con tu Director Técnico y márcalas como «No aplica».</p></div>`;

const CASILLA = (marcada, datos, nombre) => `<label class="casilla"><input type="checkbox" ${marcada ? "checked" : ""} ${datos} aria-label="${esc(nombre)}"></label>`;

function listaObservaciones() {
  const todos = grupos();
  const item = (o) => {
    const [prioridad, tono] = SEVERIDAD[o.severidad];
    const datos = [`Prioridad ${prioridad.toLowerCase()}`, o.pagina && `página ${o.pagina}`, sustentosDe(o.i).length && "con sustento", CAMBIOS[o.comparacion]].filter(Boolean).join(", ");
    return `<div class="obs ${o.i === doc.abierta ? "abierta" : ""}">${CASILLA(doc.marcadas.has(o.i), `data-marcar="${o.i}"`, `Elegir: ${o.descripcion}`)}<button data-hacer="observacion" data-i="${o.i}" ${o.i === doc.abierta ? 'aria-current="true"' : ""}><i class="punto ${tono}"></i><span><b>${esc(o.descripcion)}</b><small>${esc(datos)}</small></span>${
      o.estado === "pendiente" ? "" : marca(ESTADO_OBS[o.estado][0], TONO_OBS[o.estado])
    }</button></div>`;
  };
  const grupo = ([nombre, lista], n) => {
    const abierto = doc.grupos.get(nombre) ?? (lista.some((o) => o.i === doc.abierta) || (doc.abierta < 0 && !n));
    const elegidas = lista.filter((o) => doc.marcadas.has(o.i)).length;
    return `<div class="grupo"><div class="titulo">${CASILLA(elegidas === lista.length, `data-marcar-grupo="${esc(nombre)}"`, `Elegir todo: ${nombre}`)}<button data-hacer="grupo" data-grupo="${esc(nombre)}" aria-expanded="${abierto}"><span>${esc(nombre)}</span><b>${lista.length}</b>${icono("sigue")}</button></div>${abierto ? lista.map(item).join("") : ""}</div>`;
  };
  const n = doc.marcadas.size;
  return `<section class="tarjeta lista-obs">${filtros()}<div class="grupos" tabindex="-1">${doc.estado === "ajena" ? NOTA_AJENA : ""}${
    todos.map(grupo).join("") || vacio("Nada con este filtro", "Prueba con otro estado, otra prioridad o el otro grupo.")
  }</div>${
    n
      ? `<div class="bloque"><b>${plural(n, "elegida", "elegidas")}</b><button class="principal" data-hacer="bloque" data-a="propuestos">Usar textos propuestos</button><button data-hacer="bloque" data-a="levantada">Levantadas</button><button data-hacer="bloque" data-a="no_aplica">No aplican</button><button data-hacer="bloque" data-a="">Quitar selección</button></div>`
      : `<p class="pista">Marca varias casillas para resolverlas juntas.</p>`
  }</section>`;
}

const CAMBIOS = { nueva: "nueva en esta versión", sigue: "ya estaba en la versión anterior", reaparece: "la marcaste levantada y sigue apareciendo" };
const TONO_OBS = { levantada: "verde", por_confirmar: "ambar", no_aplica: "" };

/** Lo escrito y aún sin guardar tiene prioridad; luego lo aceptado y, si no, lo propuesto. */
const textoDe = (o) => doc.borradores.get(o.i) ?? o.texto_aplicado ?? o.texto_propuesto ?? "";

/** Panel de trabajo: qué cambiar en el manual, qué tener en la botica y por qué. */
function pintarArreglo() {
  const caja = $(".arreglo");
  if (!caja) return;
  const o = buscarObservacion(doc.abierta);
  if (!o) {
    caja.innerHTML = vacio("Elige una observación", "Aquí verás qué cambiar en tu manual, qué tener en la botica y la norma que lo pide.");
    return;
  }
  const [prioridad, tono, plazo] = SEVERIDAD[o.severidad];
  const orden = enOrden();
  const lugar = orden.findIndex((x) => x.i === o.i);
  const mover = (paso, nombre, clase) => {
    const otra = orden[lugar + paso];
    return `<button class="redondo ${clase}" aria-label="${nombre}" ${lugar >= 0 && otra ? `data-hacer="observacion" data-i="${otra.i}"` : "disabled"}>${icono("sigue")}</button>`;
  };
  const reemplaza = Boolean(o.texto_actual);
  const escrito = textoDe(o);
  const cerrada = o.estado !== "pendiente";
  const final = o.pagina_fin ?? o.pagina;
  const avisoNorma = o.norma_ajena
    ? `<div class="nota ambar"><p><b>Comprueba esta norma.</b> Trata de ${esc(o.norma_ajena)}. Es probable que no le toque a una botica.</p></div>`
    : ["derogada", "proyecto", "suspendida"].includes(o.norma_estado)
      ? `<div class="nota ambar"><p><b>Comprueba esta norma.</b> En nuestra base figura como ${ESTADOS_NORMA[o.norma_estado].toLowerCase()}.</p></div>`
      : "";
  const avisoMicro = o.microempresa === "exonerada"
    ? `<div class="nota azul"><p><b>No le toca a tu botica.</b> En Mi cuenta indicaste que es microempresa, y esta obligación no las alcanza (Ley 29459, artículo 27.4). <a href="#cuenta">Cambiar</a></p></div>`
    : o.microempresa
      ? `<div class="nota ambar"><p><b>¿Tu botica es microempresa?</b> Si lo es, esta obligación no le toca. <a href="#cuenta">Indícalo en Mi cuenta</a></p></div>`
      : "";
  caja.innerHTML = `<header><button class="cerrar" data-hacer="cerrar-arreglo">Volver a la lista</button><div class="marcas">${marca(`Prioridad ${prioridad.toLowerCase()}`, tono)}${cerrada ? marca(ESTADO_OBS[o.estado][0], TONO_OBS[o.estado]) : ""}<small>${esc([o.procedimiento, plazo.toLowerCase()].filter(Boolean).join(", "))}</small></div><b>${lugar >= 0 ? `${lugar + 1} de ${orden.length}` : ""}</b>${mover(-1, "Anterior", "atras")}${mover(1, "Siguiente", "")}</header>
  <div class="cuerpo"><div class="hacer"><h2>${esc(o.descripcion)}</h2>${o.accion ? `<p>${esc(o.accion)}</p>` : ""}${avisoNorma}${avisoMicro}
    <section><h3>${reemplaza ? "Cambia este texto en tu manual" : "Agrega este texto a tu manual"}</h3>${
      reemplaza ? `<small>Dice</small><p class="dice">${esc(o.texto_actual)}</p>` : ""
    }<label for="texto">${reemplaza ? "Debe decir" : `Va al final ${final ? `de la página ${final}` : "del manual"}`}</label><textarea id="texto" rows="${Math.max(5, Math.ceil(escrito.length / 52))}" maxlength="4000">${esc(escrito)}</textarea>${
      o.texto_cortado && escrito === o.texto_propuesto ? `<small class="alerta-corta">El texto propuesto quedó cortado al final. Complétalo antes de usarlo.</small>` : `<small>Puedes ajustarlo a cómo trabaja tu botica.</small>`
    }</section>
    <section><h3>Ten esto en la botica</h3>${
      o.evidencia.length ? `<ul>${o.evidencia.map((e) => `<li>${esc(e)}</li>`).join("")}</ul>` : "<p>Con corregir el texto basta. No se pidió otra evidencia.</p>"
    }${sustento(o.i)}</section>
    <section><h3>Por qué lo pide la norma</h3>${o.cita ? `<p><q>${esc(o.cita)}</q></p>` : ""}<p class="fuente">${
      o.norma ? `<b>${esc([o.norma, o.articulo].filter(Boolean).join(", "))}</b> ${marca(ESTADOS_NORMA[o.norma_estado] ?? "Sin verificar", TONO_NORMA[o.norma_estado])} ${o.norma_enlace ? `<a href="${esc(o.norma_enlace)}" target="_blank" rel="noopener">Abrir la norma</a>` : ""}` : "Es una sugerencia de la IA. No cita una norma."
    }</p></section></div>
    <div class="mesa"><div><span>Tu manual</span><span class="numero"></span></div><div class="hoja" tabindex="0" aria-label="Texto de la página"></div></div></div>
  <footer>${
    cerrada
      ? `<button class="principal" data-hacer="siguiente">Seguir con la siguiente</button><button data-hacer="resolver" data-a="texto">Guardar el texto</button>${o.microempresa === "exonerada" ? "" : `<button data-hacer="resolver" data-a="pendiente">Volver a pendiente</button>`}`
      : `<button class="principal" data-hacer="resolver" data-a="texto">Usar este texto y seguir</button><button data-hacer="resolver" data-a="levantada">Ya está resuelto</button><button data-hacer="resolver" data-a="por_confirmar">Por confirmar</button><button data-hacer="resolver" data-a="no_aplica">No aplica</button>`
  }</footer>`;
  cargarPagina();
}

const sustentosDe = (i) => doc.d.sustentos.filter((s) => s.observacion === i);
const sustento = (i) =>
  `<div class="sustento">${
    sustentosDe(i).map((s) =>
      `<div>${icono("clip")}<span>${esc(s.nombre)}<small>Subido el ${fecha(s.subido)}</small></span><button data-hacer="abrir" data-que="sustentos/${esc(s.id)}">Abrir</button><button data-hacer="quitar-sustento" data-id="${esc(s.id)}" aria-label="Quitar ${esc(s.nombre)}">Quitar</button></div>`
    ).join("")
  }<label class="boton">${icono("clip")}<span>Subir sustento en PDF o foto</span><input class="oculto" type="file" accept="application/pdf,image/*" multiple data-sustento="${i}"></label><small>Es opcional. Hasta 5 archivos de 10 MB, con la hoja completa y buena luz. Tapa los datos de pacientes.</small></div>`;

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
function guardarEstado(indices, estado, otros = {}) {
  const { id, d } = doc;
  const suyas = indices.map(buscarObservacion);
  for (const o of suyas) {
    // Lo último que confirmó el servidor: si falla, se vuelve a eso y no a otro cambio sin guardar.
    o.guardado ??= { estado: o.estado, texto_aplicado: o.texto_aplicado };
    o.estado = estado;
    if (otros.texto) o.texto_aplicado = otros.texto;
  }
  const pedido = indices.length === 1 ? { observacion: indices[0], estado, ...otros } : { observaciones: indices, estado, ...otros };
  const envio = guardando.then(() => pedir(`/documentos/${encodeURIComponent(id)}/avance`, pedido)).then(({ cambios }) => {
    for (const c of cambios) {
      const o = d.observaciones.find((x) => x.i === c.observacion);
      o.guardado = { estado: c.estado, texto_aplicado: c.texto };
      if (o.estado === c.estado) o.texto_aplicado = c.texto;
    }
    return cambios.length;
  });
  guardando = envio.catch(() => {});
  return envio.catch((error) => {
    for (const o of suyas) Object.assign(o, o.guardado);
    if (doc?.d === d) pintarObservaciones();
    throw error;
  });
}

/** Cambia un filtro o la agrupación. En pantalla ancha queda abierta la primera. */
function cambiarVista(cambios) {
  Object.assign(doc, cambios);
  doc.marcadas.clear();
  doc.grupos.clear();
  doc.abierta = pantallaAncha.matches ? enOrden()[0]?.i ?? -1 : -1;
  pintarObservaciones();
}

function abrirObservacion(i) {
  doc.abierta = i;
  doc.grupos.delete(nombreGrupo(buscarObservacion(i)));
  doc.enPantalla = !pantallaAncha.matches;
  document.body.classList.toggle("fija", doc.enPantalla);
  pintarObservaciones();
  $(".arreglo").focus({ preventScroll: true });
  $(".arreglo").scrollTop = 0;
  $(".obs.abierta")?.scrollIntoView({ block: "nearest" });
}
function cerrarArreglo() {
  const i = doc.abierta;
  doc.enPantalla = false;
  document.body.classList.remove("fija");
  pintarObservaciones();
  $(`.obs [data-i="${i}"]`)?.focus();
}

/** Abre la pendiente que sigue a `desde` en la lista, o cierra si ya no quedan. */
function abrirSiguiente(orden = [], desde = -1) {
  if (doc.estado !== "ajena") doc.estado = "pendiente";
  const pendientes = (lista) => lista.find((o) => o.estado === "pendiente" && o.i !== desde);
  const lugar = orden.findIndex((o) => o.i === desde);
  let o = pendientes(orden.slice(lugar + 1)) ?? pendientes(enOrden());
  if (!o && (doc.severidad || doc.estado === "ajena")) {
    Object.assign(doc, { severidad: "", estado: "pendiente" });
    o = pendientes(enOrden());
  }
  if (o) return abrirObservacion(o.i);
  doc.abierta = -1;
  cerrarArreglo();
}

async function resolver(a) {
  const i = doc.abierta;
  const orden = enOrden();
  const texto = $("#texto").value.trim();
  if (a === "texto") {
    if (!texto) throw Object.assign(new Error("Escribe el texto corregido."), { estado: 0 });
    if (/(…|\.\.\.)$/.test(texto)) throw Object.assign(new Error("El texto termina cortado. Complétalo antes de usarlo."), { estado: 0 });
  }
  const estado = a === "texto" ? "levantada" : a;
  const guardado = guardarEstado([i], estado, a === "texto" || (a === "por_confirmar" && texto) ? { texto } : a === "levantada" ? { sin_texto: true } : {});
  a === "pendiente" ? pintarObservaciones() : abrirSiguiente(orden, i);
  await guardado;
  doc?.borradores.delete(i);
  avisar(a === "texto" ? "Texto guardado para tu manual corregido" : `Guardado: ${ESTADO_OBS[estado][0].toLowerCase()}`);
}

async function resolverEnBloque(a) {
  const indices = [...doc.marcadas];
  if (a) {
    const n = plural(indices.length, "observación", "observaciones");
    const pregunta = {
      propuestos: `¿Usar el texto propuesto en ${n}? Quedarán «Por confirmar» para que el Director Técnico las revise.`,
      levantada: `¿Marcar ${n} como levantadas, sin cambiar el texto del manual?`,
      no_aplica: `¿Marcar ${n} como «No aplica»?`,
    }[a];
    if (!confirm(pregunta)) return;
  }
  doc.marcadas.clear();
  if (!a) return pintarObservaciones();
  const { d } = doc;
  const guardado = guardarEstado(indices, a === "propuestos" ? "por_confirmar" : a, a === "propuestos" ? { propuestos: true } : a === "levantada" ? { sin_texto: true } : {});
  const cambiadas = await guardado;
  // Las de texto cortado no cambian en el servidor: vuelven a como estaban.
  for (const i of indices) {
    const o = d.observaciones.find((x) => x.i === i);
    Object.assign(o, o.guardado);
  }
  if (doc?.d !== d) return;
  if (buscarObservacion(doc.abierta)?.estado !== "pendiente") doc.abierta = pantallaAncha.matches ? enOrden()[0]?.i ?? -1 : -1;
  pintarObservaciones();
  const quedan = indices.length - cambiadas;
  avisar(`${plural(cambiadas, "observación guardada", "observaciones guardadas")}${quedan ? `. ${quedan} sin texto completo: ábrelas una por una` : ""}`);
}

async function exportar(boton) {
  const { d, id } = doc;
  boton.disabled = true;
  try {
    const [{ paginas }, { perfil }] = await Promise.all([pedir(`/documentos/${encodeURIComponent(id)}/texto`), pedir("/cuenta")]);
    const nombre = titulo(d.nombre);
    const word = manualEnWord({ nombre, perfil, observaciones: d.observaciones, sustentos: d.sustentos, paginas, hoy: fecha(new Date().toISOString()) });
    const enlace = document.createElement("a");
    enlace.href = URL.createObjectURL(word);
    enlace.download = `${nombre} corregido.docx`;
    enlace.click();
    setTimeout(() => URL.revokeObjectURL(enlace.href), 60000);
    avisar("Descargamos tu manual en Word");
  } finally {
    boton.disabled = false;
  }
}

async function cargarPagina() {
  const o = buscarObservacion(doc.abierta);
  if (!o) return;
  const poner = (html) => {
    document.querySelectorAll(".mesa .hoja").forEach((h) => (h.innerHTML = html));
    document.querySelectorAll(".mesa .numero").forEach((n) => (n.textContent = o.pagina ? `Página ${o.pagina}` : ""));
  };
  if (!o.pagina) return poner("Esta observación es sobre todo el manual, no sobre una página.");
  if (!doc.paginas.has(o.pagina)) poner("Cargando la página…");
  const abierta = doc.abierta;
  const actual = doc;
  let html;
  try {
    const texto = doc.paginas.get(o.pagina) ?? (await pedir(`/documentos/${encodeURIComponent(doc.id)}/paginas/${o.pagina}`)).texto;
    actual.paginas.set(o.pagina, texto);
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
  const patron = patronDe(fragmento, "i");
  const hallado = patron && texto.match(patron);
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
    <div class="dos"><div><section class="tarjeta">${r.alertas.map((a) => filaAlerta(a)).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la alerta. Para confirmar un lote, revisa siempre el PDF oficial.")}</section>${paginador("alertas", filtros, r)}</div>${PASOS_ALERTA}</div>`;
}

const PASOS_ALERTA = `<section class="tarjeta"><header><h2>Qué hacer en tu botica</h2></header><ol class="ruta"><li><b>Compara</b>Busca el producto y el lote del PDF oficial en tu almacén y anaqueles.</li><li><b>Separa</b>Si lo tienes, retíralo de la venta y rotúlalo para que nadie lo dispense.</li><li><b>Sigue la alerta</b>Haz lo que indica el PDF oficial y coordina con tu proveedor.</li><li><b>Deja registro</b>Anota la fecha, quién revisó y el resultado, aunque no tengas el lote.</li></ol></section>`;

async function alerta(clave) {
  const [a, recientes] = await Promise.all([pedir(`/alertas/${encodeURIComponent(clave)}`), pedir("/alertas")]);
  const otras = recientes.alertas.filter((x) => x.clave !== a.clave && x.tipo === a.tipo).slice(0, 4);
  // Une las líneas cortadas del PDF y separa los puntos numerados.
  const parrafos = a.texto.split(/\n\s*(?=\d{1,2}\.\s)/).map((p) => p.replace(/\s+/g, " ").trim()).filter(Boolean);
  return `<a class="volver" href="#alertas">Volver a alertas</a><section class="panel aviso"><div><h1>${esc(a.titulo)}</h1><p>Alerta ${esc(a.clave)}, ${fecha(a.fecha)}${a.tipo ? `. ${esc(a.tipo_texto)}` : ""}</p></div>${envase(a.tipo)}<div class="acciones">${
    externo(a.pdf, "Abrir el PDF oficial", "claro")
  }${externo(a.ficha, "Ver en DIGEMID", "velo")}</div></section>
    <div class="nota ambar"><p>Compara el producto y el lote con el PDF oficial. El texto de abajo se leyó automáticamente y puede tener errores.</p></div>
    <div class="dos"><section class="tarjeta"><header><h2>Texto de la alerta</h2></header><div class="relleno lectura">${
      parrafos.map((p) => `<p>${esc(p)}</p>`).join("") || "<p>Esta alerta aún no tiene texto. Abre el PDF oficial.</p>"
    }</div></section><div class="pila">${PASOS_ALERTA}${
      otras.length ? `<section class="tarjeta"><header><h2>${a.tipo ? "Otras del mismo tipo" : "Otras alertas"}</h2><a href="#alertas">Ver todas</a></header>${otras.map((x) => filaAlerta(x, false)).join("")}</section>` : ""
    }</div></div>`;
}

const ESTADOS_NORMA = {
  vigente: "Vigente", modificada: "Modificada", derogada: "Derogada", derogada_parcialmente: "Derogada en parte",
  suspendida: "Suspendida", proyecto: "Proyecto", sin_verificar: "Sin verificar",
};

async function normas(_, filtros) {
  const [r, resumen, c] = await Promise.all([pedir(`/normas?${new URLSearchParams(filtros)}`), pedir("/normas/resumen"), pedir("/cuenta")]);
  const fila = (n) =>
    `<div class="fila"><span class="cuadro ${TONO_NORMA[n.estado] ?? ""}">${icono("normas")}</span><span><b>${esc(n.titulo)}</b><small>${
      [n.fecha ? fecha(n.fecha) : n.anio, n.por && `${ESTADOS_NORMA[n.estado]} por ${n.por}`].filter(Boolean).map(esc).join(". ")
    }</small>${n.nota ? `<small>${esc(n.nota)}</small>` : ""}${
      n.prueba ? `<details><summary>Ver qué respalda este estado</summary><q>${esc(n.prueba)}</q>${n.prueba_enlace ? ` <a href="${esc(n.prueba_enlace)}" target="_blank" rel="noopener">Abrir la fuente</a>` : ""}</details>` : ""
    }</span>${marca(ESTADOS_NORMA[n.estado] ?? n.estado_texto, TONO_NORMA[n.estado])}${externo(n.enlace, "Abrir")}</div>`;
  const estados = Object.entries(ESTADOS_NORMA).filter(([k]) => resumen.estados[k]).map(([k, t]) =>
    `<a href="#normas?estado=${k}" ${filtros.estado === k ? 'aria-current="true"' : ""}><span>${t}</span><b>${resumen.estados[k]}</b><progress max="${resumen.total}" value="${resumen.estados[k]}" class="${TONO_NORMA[k] ?? ""}" aria-hidden="true"></progress></a>`
  ).join("");
  return cabecera("Normas", `${plural(r.total, "norma", "normas")}${filtros.q || filtros.estado ? " con este filtro" : " en la base de RegAlert"}.`, c.administrador ? `<a class="boton principal" href="#base">${icono("base")}Ver qué falta en la base</a>` : "") +
    `<div class="herramientas">${buscador("Busca por número, como 014-2011", filtros.q)}<select id="estado" aria-label="Estado de la norma"><option value="">Todos los estados</option>${
      Object.entries(ESTADOS_NORMA).map(([k, t]) => `<option value="${k}" ${filtros.estado === k ? "selected" : ""}>${t}</option>`).join("")
    }</select></div>
    <div class="dos"><div><section class="tarjeta">${r.normas.map(fila).join("") || vacio("Sin resultados", "Prueba con otra palabra o con el número de la norma.")}</section>${paginador("normas", filtros, r)}</div>
    <section class="tarjeta"><header><h2>Estado de la base</h2>${filtros.estado ? `<a href="#normas">Ver todas</a>` : ""}</header><div class="barras">${estados}</div><div class="relleno"><small>«Sin verificar» quiere decir que aún no confirmamos si sigue vigente. Antes de citarla, revisa la fuente oficial.</small></div></section></div>`;
}

/** Solo administradores: qué hay cargado y qué falta para usarla como fuente. */
async function base() {
  const b = await pedir("/base-legal");
  const pct = (n, total) => (total ? Math.floor((n / total) * 100) : 0);
  const cifras = [
    [b.total, "Normas registradas"], [`${pct(b.con_pdf, b.total)} %`, `Con PDF guardado (${b.con_pdf})`],
    [`${pct(b.con_texto, b.total)} %`, `Con texto completo (${b.con_texto})`], [`${pct(b.comprobadas, b.total)} %`, `Con estado comprobado (${b.comprobadas})`],
  ];
  const celda = (n, total) => `<td><span class="${n === total ? "" : "falta"}">${n}</span></td>`;
  const pendientes = (nombre, explica, lista, texto) =>
    `<section class="tarjeta"><header><h2>${nombre}</h2>${marca(lista.length, lista.length ? "ambar" : "verde")}</header>${
      lista.length ? `<div class="relleno"><p>${explica}</p><ul class="simple">${lista.map(texto).join("")}</ul></div>` : `<div class="relleno"><p>Nada pendiente.</p></div>`
    }</section>`;
  const conEnlace = (n) => `<li>${n.enlace ? `<a href="${esc(n.enlace)}" target="_blank" rel="noopener">${esc(n.titulo)}</a>` : esc(n.titulo)}</li>`;
  const porVerificar = b.total - b.comprobadas;
  return `<a class="volver" href="#normas">Volver a normas</a>` + cabecera("Base legal", `Solo lo ven los administradores.${b.ultima_comprobacion ? ` Última comprobación de vigencia: ${fecha(b.ultima_comprobacion)}.` : ""}`) +
    `<div class="cifras fijas">${cifras.map(([n, t]) => `<div><b>${n}</b><small>${t}</small></div>`).join("")}</div>
    <div class="dos"><section class="tarjeta"><header><h2>Por tipo de norma</h2></header><div class="deslizable"><table class="datos"><thead><tr><th>Tipo</th><th>Registradas</th><th>Con PDF</th><th>Con texto</th><th>Comprobadas</th></tr></thead><tbody>${
      b.tipos.map((t) => `<tr><th>${esc(t.tipo)}</th><td>${t.total}</td>${celda(t.con_pdf, t.total)}${celda(t.con_texto, t.total)}${celda(t.comprobadas, t.total)}</tr>`).join("")
    }</tbody></table></div></section>
    <div class="pila"><section class="tarjeta"><header><h2>Vigencia por comprobar</h2>${marca(porVerificar, porVerificar ? "ambar" : "verde")}</header><div class="relleno"><p>Hasta comprobarlas, no deben presentarse como vigentes.</p><a class="boton" href="#normas?estado=sin_verificar">Ver la lista</a></div></section>${
      pendientes("Faltan cargar", "Las citan otras normas o los manuales y aún no están en la base.", b.faltantes, (f) => `<li>${esc(f.titulo)}${f.veces ? ` <small>citada ${plural(f.veces, "vez", "veces")}</small>` : ""}</li>`)
    }${pendientes("Sin PDF guardado", "Están registradas, pero no tenemos su documento.", b.sin_pdf, conEnlace)}${
      pendientes("Con texto incompleto", "Tienen PDF, pero no se pudo leer entero. Las respuestas pueden omitir partes.", b.sin_texto, conEnlace)
    }</div></div>`;
}

const CAMPOS_PERFIL = [
  ["botica", "Nombre de la botica o farmacia", 'maxlength="120" autocomplete="organization"'],
  ["ruc", "RUC", 'inputmode="numeric" maxlength="11" pattern="[0-9]{11}" title="11 números"'],
  ["direccion", "Dirección", 'maxlength="160" autocomplete="street-address"'],
  ["distrito", "Distrito", 'maxlength="80"'],
  ["director_tecnico", "Director Técnico", 'maxlength="120"'],
  ["colegiatura", "N.º de colegiatura (CQFP)", 'inputmode="numeric" maxlength="12" pattern="[0-9]{3,12}" title="Solo números"'],
];

const MICROEMPRESA = [["", "No lo sé"], ["si", "Sí, está calificada como microempresa"], ["no", "No"]];

async function cuenta() {
  const c = await pedir("/cuenta");
  const porVerificar = c.pagos.find((p) => p.estado === "pendiente" && p.concepto.startsWith("Plan"));
  const planes = PLANES.map(({ clave, nombre, precio, para, incluye }) => {
    const actual = c.plan_clave === clave;
    const accion = porVerificar ? "" : `<a class="boton ${actual || !c.plan ? "principal" : ""}" href="#pagar/${clave}">${actual ? "Renovar 30 días" : c.plan ? "Cambiar a este plan" : "Pagar con Yape"}</a>`;
    return `<section class="tarjeta plan ${actual ? "actual" : ""}"><b>${nombre}${actual ? ` ${marca("Tu plan", "azul")}` : ""}</b><strong>S/ ${precio}</strong><p>${para}. ${incluye[0]}.</p>${accion}</section>`;
  }).join("");
  const llenos = CAMPOS_PERFIL.filter(([k]) => c.perfil[k]).length + (c.perfil.microempresa ? 1 : 0);
  const campos = CAMPOS_PERFIL.length + 1;
  const quedan = diasQueQuedan(c);
  const vencido = PLANES.find((p) => p.clave === c.plan_vencido);
  const vence = c.plan_vence
    ? `Vence el ${fecha(c.plan_vence)}${quedan <= 5 ? `, ${quedan ? `en ${plural(quedan, "día", "días")}` : "hoy"}` : ""}`
    : vencido ? `Tu plan ${vencido.nombre} venció el ${fecha(c.vencio)}. Tus alertas y documentos siguen aquí.` : "Las alertas son gratis. Con un plan consultas las normas con IA.";
  const estadoPlan = porVerificar
    ? `<div class="nota ambar"><p>Estamos verificando tu pago de ${soles(porVerificar.monto)}. Te avisamos por Telegram.</p></div>`
    : c.plan
    ? `<div class="acciones"><a class="boton ${quedan !== null && quedan <= 5 ? "principal" : ""}" href="#pagar/${esc(c.plan_clave)}">Renovar 30 días</a><a class="boton" href="#pagar/recarga">Recargar ${RECARGA.consultas} consultas</a></div>`
    : vencido ? `<a class="boton principal" href="#pagar/${vencido.clave}">Renovar plan ${vencido.nombre}</a>` : "";
  return cabecera("Mi cuenta", `${c.nombre ? `${esc(c.nombre)}. ` : ""}Los datos de tu botica salen en el manual corregido.`) +
    `<div class="dos mi-cuenta"><section class="tarjeta"><header><h2>Datos de tu botica</h2>${marca(`${llenos} de ${campos} completos`, llenos === campos ? "verde" : "ambar")}</header><form id="perfil" class="relleno">${
      CAMPOS_PERFIL.map(([k, t, otros]) => `<label>${t}<input name="${k}" value="${esc(c.perfil[k])}" ${otros}></label>`).join("")
    }<label class="ancho">¿Tu establecimiento es microempresa?<select name="microempresa">${
      MICROEMPRESA.map(([k, t]) => `<option value="${k}" ${(c.perfil.microempresa ?? "") === k ? "selected" : ""}>${t}</option>`).join("")
    }</select><small>A una microempresa no le toca tener disponible el 30 % en genéricos. Es microempresa si vende hasta 150 UIT al año; confírmalo con tu contador o en el REMYPE.</small></label><button class="principal">Guardar datos</button></form></section>
    <div class="pila"><section class="tarjeta"><header><h2>Tu plan</h2></header><div class="fila"><span class="cuadro azul">${icono("cuenta")}</span><span><b>${c.plan ? `Plan ${esc(c.plan)}` : "Sin plan activo"}</b><small>${esc(vence)}</small></span></div>${estadoPlan ? `<div class="relleno">${estadoPlan}</div>` : ""}</section>${
      c.administrador ? `<section class="tarjeta"><header><h2>Administración</h2></header><div class="relleno"><p>Verifica pagos y gestiona los planes de tus usuarios.</p><a class="boton principal" href="#admin">${icono("candado")}Abrir el panel</a></div></section>` : ""
    }
    <section class="tarjeta"><header><h2>Seguridad</h2></header><div class="fila"><span class="cuadro azul">${icono("telegram")}</span><span><b>Unida a tu Telegram${c.telefono ? `, teléfono ${esc(c.telefono)}` : ""}</b><small>Solo entra quien recibe el código en ese chat.</small></span></div>${
      c.google ? `<div class="fila"><span class="cuadro azul">${icono("candado")}</span><span><b>También entras con Google</b><small>No guardamos tu correo.</small></span><button data-hacer="quitar-google">Quitar</button></div>` : ""
    }<div class="relleno"><ul class="lista"><li>${icono("ok")}<span>Cada código sirve una vez y vence en 10 minutos.</span></li><li>${icono("ok")}<span>La sesión se cierra sola a las 8 horas.</span></li><li>${icono("ok")}<span>El bot te avisa cada vez que alguien entra.</span></li><li>${icono("ok")}<span>Activa la verificación en dos pasos en los ajustes de Telegram.</span></li></ul><button data-hacer="cerrar-sesiones">${icono("salir")}Cerrar en todos los equipos</button></div></section></div></div>
    <h2 class="corte" id="planes">Planes por 30 días</h2><div class="planes">${planes}</div><section class="tarjeta"><header><h2>Pagos</h2></header>${
      c.pagos.map((p) => `<div class="fila"><span><b>${esc(p.concepto)}</b><small>${fecha(p.fecha)}${p.operacion ? `, operación ${esc(p.operacion)}` : ""}${p.captura ? ", con captura" : ""}</small></span>${
        p.id && p.estado === "pendiente" ? botonCaptura(p.captura ? "Cambiar captura" : "Adjuntar captura", `data-captura="${esc(p.id)}"`) : ""
      }${marca(p.estado === "confirmado" ? "Confirmado" : p.estado === "rechazado" ? "Rechazado" : "Por verificar", p.estado === "confirmado" ? "verde" : p.estado === "rechazado" ? "rojo" : "ambar")}<strong>${soles(p.monto)}</strong></div>`).join("") ||
      vacio("Sin pagos", "Cuando pagues un plan o una revisión, aparecerá aquí.")
    }</section>`;
}

const hoyLima = () => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Lima" }).format(new Date());
const diasQueQuedan = (c) => c.plan_vence ? Math.round((Date.parse(c.plan_vence) - Date.parse(hoyLima())) / 86400000) : null;

/** Pago de un plan o de una recarga. */
async function pagar(clave) {
  const c = await pedir("/cuenta");
  const plan = PLANES.find((p) => p.clave === clave);
  const recarga = clave === "recarga";
  if (!plan && !recarga) return `<section class="tarjeta">${vacio("Ese plan no existe", "Elige uno en tu cuenta.", `<a class="boton" href="#cuenta">Ver planes</a>`)}</section>`;
  if (recarga && !c.plan) return `<section class="tarjeta">${vacio("Primero necesitas un plan", "Las recargas suman consultas a un plan activo.", `<a class="boton" href="#cuenta">Ver planes</a>`)}</section>`;
  // Sin esto, quien vuelve a esta página podría yapear dos veces.
  const enCurso = c.pagos.find((p) => p.estado === "pendiente" && p.concepto.startsWith(recarga ? "Recarga" : "Plan"));
  if (enCurso) {
    return `<section class="tarjeta">${vacio("Ya recibimos tu pago", `Estamos verificando ${soles(enCurso.monto)}, operación ${enCurso.operacion}. No pagues de nuevo: te avisaremos por Telegram.`, `<a class="boton" href="#cuenta">Ver mi cuenta</a>`)}</section>`;
  }
  const monto = recarga ? RECARGA.precio : plan.precio;
  const nombre = recarga ? `${RECARGA.consultas} consultas más` : `Plan ${plan.nombre}`;
  const renueva = plan && c.plan_clave === clave;
  const cambia = plan && c.plan && !renueva;
  const explica = recarga
    ? "Se usan solo cuando se acaba el cupo de tu plan. No vencen mientras tu plan siga activo."
    : renueva ? `Tu plan vence el ${fecha(c.plan_vence)}. Los 30 días se suman a los que te quedan.`
    : "Dura 30 días desde que verificamos el pago. No se renueva solo ni te cobramos después.";
  return `<a class="volver" href="#cuenta">Volver a mi cuenta</a>
    <section class="tarjeta pago"><div>${
      cambia ? `<div class="nota ambar"><p>Hoy tienes el plan ${esc(c.plan)} hasta el ${fecha(c.plan_vence)}. El nuevo plan empieza al verificar el pago y reemplaza los días que te quedan.</p></div>` : ""
    }<h1>${nombre}: ${soles(monto)}</h1><p>${explica}</p>${
      plan ? `<ul class="lista">${plan.incluye.map((x) => `<li>${icono("ok")}<span>${x}</span></li>`).join("")}</ul>` : ""
    }</div>${
      c.yape
        ? `<ol>${pasosYape(c.yape, monto, "/cuenta/pago", clave)}<li>Verificamos el pago y te avisamos por Telegram.</li></ol>`
        : `<div><p>Por ahora este pago se coordina en Telegram.</p>${enBot("Pedir en Telegram", "principal")}</div>`
    }</section>`;
}

const ayudas = { cabecera, vacio, ficha, fecha, momento, soles, plural, buscador, paginador };
const admin = (parte, filtros) => panel(parte, filtros, ayudas);

// --- Navegación ---

const PAGINAS = { inicio, documentos, alertas, normas, cuenta, base, pagar, admin };
/** Páginas sin lugar propio en el menú: la que se marca y su título. */
const DENTRO_DE = { base: ["normas", "Base legal"], pagar: ["cuenta", "Pagar"], admin: ["cuenta", "Administrar"] };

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
    a.getAttribute("href") === `#${DENTRO_DE[nombre]?.[0] ?? nombre}` ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current")
  );
  document.title = `${DENTRO_DE[nombre]?.[1] ?? MENU.find(([k]) => k === nombre)[1]} | RegAlert`;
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
    document.body.classList.remove("fija");
    if (doc?.d.observaciones.length && pantallaAncha.matches) doc.abierta = enOrden()[0]?.i ?? -1;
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

const panelVencido = (error) => error.estado === 403 && leerRuta().nombre === "admin" && !panelAbierto();

function fallo(error) {
  if (error.estado === 401) {
    if (doc) destino = `documentos/${doc.id}`;
    cerrarSesion();
    return configurada() ? pintarIngreso(error.message) : pintarEntrada(error.message);
  }
  // Venció el panel: se vuelve a pedir la llave en la misma página.
  if (panelVencido(error)) return void pintar().then(() => avisar(error.message));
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
  ...accionesPanel(() => pintar(), (texto) => avisar(texto)),
  entrar: () => (location.hash = "entrar"),
  google: irAGoogle,
  "quitar-google": async () => {
    await quitarGoogle();
    await pintar();
    avisar("Quitamos tu cuenta de Google");
  },
  salir: () => {
    cerrarSesion();
    cerrarPanel();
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
  detalle: () => {
    $("#detalle").showModal();
    $("#detalle").scrollTop = 0;
  },
  "cerrar-detalle": () => $("#detalle").close(),
  prioridad: (b) => {
    cambiarVista({ severidad: doc.severidad === b.dataset.valor ? "" : b.dataset.valor });
    $(`[data-valor="${b.dataset.valor}"]`)?.focus({ preventScroll: true });
  },
  observacion: (b) => abrirObservacion(Number(b.dataset.i)),
  grupo: (b) => {
    const nombre = b.dataset.grupo;
    doc.grupos.set(nombre, b.getAttribute("aria-expanded") === "false");
    pintarObservaciones();
    document.querySelector(`[data-grupo="${CSS.escape(nombre)}"]`)?.focus({ preventScroll: true });
  },
  siguiente: () => abrirSiguiente(enOrden(), doc.abierta),
  "cerrar-arreglo": cerrarArreglo,
  resolver: (b) => resolver(b.dataset.a),
  bloque: (b) => resolverEnBloque(b.dataset.a),
  exportar,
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
  "cerrar-sesiones": async () => {
    if (!confirm("¿Cerrar RegAlert en todos los equipos? También saldrás de este.")) return;
    await pedir("/cuenta/cerrar-sesiones", {});
    cerrarSesion();
    location.hash = "entrar";
    avisar("Cerramos todas tus sesiones");
  },
  "copiar-yape": async (b) => {
    await navigator.clipboard.writeText(b.dataset.numero);
    avisar("Número copiado");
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
    error.estado === 401 || panelVencido(error) ? fallo(error) : avisar(error.estado === undefined ? "No se pudo completar. Intenta de nuevo." : error.message);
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
  if (evento.target.id === "perfil") {
    await intentar(async () => {
      await pedir("/cuenta/perfil", Object.fromEntries(new FormData(evento.target)));
      avisar("Datos guardados");
    });
    boton.disabled = false;
    return;
  }
  if (evento.target.id === "dar-plan") {
    await intentar(() => darPlan(evento.target, pintar, avisar));
    boton.disabled = false;
    return;
  }
  if (evento.target.id === "pago") {
    await intentar(async () => {
      const { ruta, concepto } = evento.target.dataset;
      // Primero la foto: si no sirve, se avisa antes de reportar el pago.
      const elegida = evento.target.captura.files[0];
      const foto = elegida && await prepararCaptura(elegida);
      const { pago } = await pedir(ruta, { operacion: evento.target.operacion.value, ...(concepto && { concepto }) });
      const subida = !foto || await subirCaptura(pago, foto).then(() => true, () => false);
      if (concepto) location.hash = "cuenta";
      else await pintar();
      avisar(subida ? "Recibimos tu pago. Te avisaremos por Telegram cuando lo verifiquemos." : "Recibimos tu pago, pero la captura no se subió. Agrégala desde Mi cuenta.");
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
  const { nombre, parte, filtros } = leerRuta();
  const nuevos = Object.entries({ ...filtros, ...cambios, pagina: "" }).filter(([, v]) => v);
  history.replaceState(null, "", `#${nombre}${parte && `/${parte}`}${nuevos.length ? `?${new URLSearchParams(nuevos)}` : ""}`);
  return pintar();
};
let relojBusqueda;
document.addEventListener("input", ({ target }) => {
  if (target.id === "texto") doc.borradores.set(doc.abierta, target.value);
  if (target.id !== "buscar") return;
  clearTimeout(relojBusqueda);
  relojBusqueda = setTimeout(() => target.isConnected && irConFiltros({ q: target.value.trim() }), 350);
});
document.addEventListener("click", ({ target }) => {
  const menu = $(".mas[open]");
  if (menu && (!menu.contains(target) || target.closest("button"))) menu.open = false;
});
document.addEventListener("change", ({ target }) => {
  if (target.id === "estado") irConFiltros({ estado: target.value });
  // El mes y el rango de fechas se excluyen: elegir uno limpia el otro.
  if (target.dataset.filtro) {
    const limpia = target.dataset.filtro === "mes" ? { desde: "", hasta: "" } : /desde|hasta/.test(target.dataset.filtro) ? { mes: "" } : {};
    irConFiltros({ ...limpia, [target.dataset.filtro]: target.value });
  }
  if (target.dataset.captura && target.files.length) {
    intentar(async () => {
      await subirCaptura(target.dataset.captura, await prepararCaptura(target.files[0]));
      await pintar();
      avisar("Captura guardada");
    });
  }
  if (target.dataset.capturaAdmin && target.files.length) intentar(() => capturaDelPanel(target, pintar, avisar));
  if (target.dataset.poes !== undefined && target.files.length) intentar(() => subirDocumento(target));
  if (target.dataset.sustento && target.files.length) intentar(() => subirSustentos(target));
  if (target.dataset.vista === "agrupar") cambiarVista({ agrupar: target.value });
  if (target.dataset.vista === "estado") {
    const [origen, estado] = target.value.split(":");
    cambiarVista({ origen, estado });
  }
  if (target.dataset.vista) $(`[data-vista="${target.dataset.vista}"]`).focus({ preventScroll: true });
  if (target.dataset.marcar || target.dataset.marcarGrupo) {
    const elegidas = target.dataset.marcar
      ? [Number(target.dataset.marcar)]
      : grupos().find(([n]) => n === target.dataset.marcarGrupo)[1].map((o) => o.i);
    elegidas.forEach((i) => target.checked ? doc.marcadas.add(i) : doc.marcadas.delete(i));
    const donde = target.dataset.marcar ? `[data-marcar="${target.dataset.marcar}"]` : `[data-marcar-grupo="${CSS.escape(target.dataset.marcarGrupo)}"]`;
    pintarObservaciones();
    $(donde)?.focus({ preventScroll: true });
  }
});
document.addEventListener("keydown", ({ key }) => {
  if (key === "Escape" && doc?.enPantalla) cerrarArreglo();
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
