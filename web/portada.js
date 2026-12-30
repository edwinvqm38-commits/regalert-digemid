// Portada pública. Las imágenes son capturas de la demostración
// (demo.js), en imagenes/: si cambia el diseño por dentro, hay que volver a tomarlas.
import { CONFIG } from "./config.js";
import { envase, PORTADA } from "./dibujos.js";
import { enBot, esc, icono, LOGO, marca } from "./piezas.js";
import { PLANES, RECARGA } from "./planes.js";

const LOGO_INICIO = LOGO.replace("#inicio", "#");
const punto = (texto) => `<li>${icono("ok")}<span>${texto}</span></li>`;

/** Captura de escritorio, o la de celular si la pantalla es angosta. */
const captura = (nombre, texto) =>
  `<picture><source media="(max-width: 640px)" srcset="imagenes/${nombre}-celular.webp" width="780" height="1500"><img src="imagenes/${nombre}.webp" width="1920" height="1200" alt="${texto}" loading="lazy" decoding="async"></picture>`;
const vista = (nombre, titulo, texto, puntos) =>
  `<div class="ventana"><div class="puntos" aria-hidden="true"><i></i><i></i><i></i></div>${captura(nombre, titulo)}</div><div><h3>${titulo}</h3><p>${texto}</p><ul class="lista">${puntos.map(punto).join("")}</ul></div>`;

export const RECORRIDO = [
  {
    nombre: "Tu manual",
    vista: vista("revision", "La observación y tu página, una al lado de la otra", "Tocas una observación y ves resaltada la línea de tu manual que hay que corregir.", ["Qué dice tu manual y qué exige la norma", "Texto propuesto, listo para copiar", "Separa lo respaldado por la norma de las sugerencias de la IA"]),
  },
  {
    nombre: "Alertas",
    vista: vista("alertas", "Las alertas de DIGEMID, ordenadas y con buscador", "Escribe un producto o un número y llega al documento oficial.", ["De qué trata cada alerta, a simple vista", "Búsqueda dentro del texto del PDF", "Enlace al PDF oficial para comparar el lote"]),
  },
  {
    nombre: "Normas",
    vista: vista("normas", "Qué norma cambió y cuál la modificó", "Filtra por estado antes de citar una norma en tu documentación.", ["Modificadas, derogadas y proyectos", "La norma que hizo el cambio", "«Sin verificar» cuando aún no lo confirmamos"]),
  },
];

/** Cómo se pide un plan en el bot, resumido del mensaje real. */
export const chatDelPlan = ({ nombre, clave, precio }) =>
  `<p class="mio">/suscribirme ${clave}</p>
  <p><b>💳 Plan ${nombre}, S/${precio}</b>1️⃣ Yapea S/${precio} al número que te muestro aquí.<br>2️⃣ Escribe /pague y tu número de operación.</p>
  <p class="mio">/pague 000123456</p>
  <p><b>✅ Recibimos tu código de operación</b>En cuanto lo verifiquemos, activamos tu plan.</p>`;

const telefono = (contenido, id = "") =>
  `<div class="telefono"><div><header>${LOGO_INICIO}<small>Ejemplo de conversación</small></header><div ${id ? `id="${id}" aria-live="polite"` : ""}>${contenido}</div></div></div>`;

const PASOS = [
  ["Sube tu manual", "Súbelo en la web o envía el PDF al bot desde tu celular. El análisis inicial es gratis."],
  ["Decide si quieres la revisión", "Ves el precio antes de aceptar. Pagas con Yape solo si te conviene."],
  ["Corrige con la norma al lado", "Abres la web y avanzas observación por observación, con la página de tu manual a la vista."],
];

const CANALES = [
  ["Subir un manual para revisar", 1, 1],
  ["Recibir avisos y alertas nuevas", 1, 0],
  ["Preguntar a la IA y pagar con Yape", 1, 0],
  ["Leer las observaciones junto a tu página", 0, 1],
  ["Buscar alertas y normas con filtros", 0, 1],
  ["Ver el estado de tus documentos", 1, 1],
];

const PREGUNTAS = [
  ["¿Tengo que dejar de usar el bot?", "No. El bot sigue igual y la web muestra los mismos datos."],
  ["¿Quién puede ver mis documentos?", "Solo se abren con la cuenta de Telegram que los envió. Cada archivo se abre con un enlace que vence a los pocos minutos."],
  ["¿Reemplaza al director técnico?", "No. La revisión es orientativa y muestra la norma que la sustenta. El director técnico decide qué se aplica."],
  ["¿De dónde salen las alertas y las normas?", "De publicaciones oficiales, y casi todas enlazan a su fuente. RegAlert no es una página de DIGEMID."],
  ["¿Qué pasa si se me acaban las consultas?", `Esperas a que tu cupo se renueve o escribes /recargar en el bot: ${RECARGA.consultas} consultas más por S/ ${RECARGA.precio}, para cualquier plan activo. Se usan solo cuando se acaba tu cupo y no vencen mientras tu plan siga activo.`],
  ["¿Los planes se renuevan solos?", "No. Duran 30 días y los renuevas cuando quieras, con un nuevo Yape."],
];

export function portada(mensaje, lista) {
  const boton = (hacer, texto, clase, dibujo = "") => `<button class="${clase}" data-hacer="${hacer}">${dibujo ? icono(dibujo) : ""}${texto}</button>`;
  const probar = (clase) => boton("demo", "Probar la demostración", clase);
  const entrar = (clase) => lista ? boton("entrar", "Entrar a mi cuenta", clase) : "";
  const ir = (texto, a) => `<button class="enlace" data-hacer="ir" data-a="${a}">${texto}</button>`;
  const si = (vale) => vale ? `<span class="si">${icono("ok")}<span class="oculto">Sí</span></span>` : `<span class="oculto">No</span>`;

  return `<div class="sitio">
  <header class="tope portada-tope">${LOGO_INICIO}${ir("Cómo funciona", "pasos")}${ir("Qué ves", "ver")}${ir("Planes", "planes")}${ir("Preguntas", "preguntas")}${enBot("Abrir el bot", "velo")}${lista ? boton("entrar", "Entrar", "claro") : boton("demo", "Ver demo", "claro")}</header>
  <main tabindex="-1" class="portada"><div><h1>Tu botica, lista para la inspección</h1><p>Revisa tu manual con la norma al lado y ten a mano las alertas y normas de DIGEMID. En la web y en Telegram, con una sola cuenta.</p>${
    mensaje ? `<div class="nota ambar" role="alert"><p>${esc(mensaje)}</p></div>` : ""
  }<div class="acciones">${entrar("claro")}${enBot("Abrir el bot", lista ? "velo" : "claro")}${probar("velo")}</div><small>${
    lista ? "El bot te da un código y entras. Sin contraseñas." : "La demostración se abre sin registrarte. La entrada a tu cuenta se abrirá pronto."
  }</small></div>
  <div class="escena"><div class="ventana"><div class="puntos" aria-hidden="true"><i></i><i></i><i></i></div><img src="imagenes/panel.webp" width="1920" height="1200" alt="Panel de RegAlert con los documentos pendientes y las últimas alertas" fetchpriority="high"></div><div class="celular"><img src="imagenes/revision-celular.webp" width="780" height="1500" alt="Una observación del manual vista en el celular"></div><div class="aviso-flota">${envase("falsificado")}<span><b>Producto falsificado</b><small>Alerta 146-2026</small></span></div></div></main>
  <section class="franja" id="pasos"><h2>Del PDF en tu celular a un manual corregido</h2><div class="pasos">${
    PASOS.map(([titulo, texto], i) => `<div><b>${i + 1}</b><h3>${titulo}</h3><p>${texto}</p></div>`).join("")
  }</div></section>
  <section class="franja clara" id="ver"><h2>Mira cómo se trabaja por dentro</h2><div class="herramientas" role="group" aria-label="Partes de la web">${
    RECORRIDO.map(({ nombre }, i) => `<button class="filtro" data-hacer="recorrido" data-i="${i}" aria-pressed="${i === 0}">${nombre}</button>`).join("")
  }</div><div class="recorrido" id="recorrido" aria-live="polite">${RECORRIDO[0].vista}</div><div class="centro">${probar("principal")}</div></section>
  <section class="franja oscura par"><div><h2>El bot te avisa. La web te da el espacio para trabajar.</h2><p>Los dos usan los mismos datos. Empiezas en uno y sigues en el otro.</p>${enBot("Abrir el bot", "claro")}</div>
  <table class="canales"><thead><tr><th scope="col"><span class="oculto">Tarea</span></th><th scope="col">Telegram</th><th scope="col">Web</th></tr></thead><tbody>${
    CANALES.map(([tarea, telegram, web]) => `<tr><th scope="row">${tarea}</th><td>${si(telegram)}</td><td>${si(web)}</td></tr>`).join("")
  }</tbody></table></section>
  <section class="franja" id="planes"><h2>Los mismos planes del bot</h2><p>Elige uno y mira cómo se pide en Telegram. Duran 30 días y no se renuevan solos.</p><div class="oferta"><div>${
    PLANES.map(({ nombre, precio, para, incluye }, i) =>
      `<button class="opcion" data-hacer="plan" data-i="${i}" aria-pressed="${i === 0}"><span><b>${nombre}</b><small>${incluye[0]}</small></span><strong>S/ ${precio}</strong><ul class="lista">${[para, ...incluye.slice(1)].map(punto).join("")}</ul></button>`
    ).join("")
  }</div>${telefono(chatDelPlan(PLANES[0]), "chat-plan")}</div><p class="gratis">${marca("Recarga", "azul")} ${RECARGA.consultas} consultas más por S/ ${RECARGA.precio}, para cualquier plan activo. Se usan solo cuando se acaba tu cupo.</p><p class="gratis">${marca("Gratis", "verde")} Las alertas de DIGEMID, las normas nuevas y el análisis inicial de tu manual. La revisión con IA de un manual se cotiza aparte, según sus páginas.</p></section>
  <section class="franja clara par"><div><h2>Tus documentos son solo tuyos</h2><p>Un manual describe cómo trabaja tu negocio. Por eso la web se construyó cerrada desde el inicio.</p></div><ul class="lista seguros">${
    ["Entras con un código del bot: no guardamos contraseñas", "Cada cuenta ve únicamente lo que envió", "Los archivos se abren con enlaces que vencen en 5 minutos", "La sesión se cierra sola a las 8 horas"].map((x) => `<li>${icono("candado")}<span>${x}</span></li>`).join("")
  }</ul></section>
  <section class="franja" id="preguntas"><h2>Preguntas frecuentes</h2>${PREGUNTAS.map(([p, x]) => `<details><summary>${p}</summary><p>${x}</p></details>`).join("")}</section>
  <section class="portada cierre"><div><h2>Empieza con el manual que ya tienes</h2><div class="acciones">${entrar("claro")}${enBot("Abrir el bot", lista ? "velo" : "claro")}</div></div>${PORTADA}</section>
  <footer>${LOGO_INICIO}<p>Apoyo documentario para boticas y farmacias del Perú. Servicio independiente, sin vínculo con DIGEMID.</p>${CONFIG.bot ? enBot("Abrir el bot", "velo") : ""}</footer></div>`;
}

/** Página para entrar. vincular: Google ya respondió y falta el código del bot. */
export function ingreso(mensaje, codigo, vincular) {
  const google = CONFIG.clienteGoogle && !vincular
    ? `<p class="separa">o</p><button data-hacer="google">Continuar con Google</button><small>La primera vez te pediremos también el código del bot, para saber cuáles son tus documentos.</small>`
    : "";
  return `<div class="sitio ingreso"><header class="tope">${LOGO_INICIO}${enBot("Abrir el bot", "velo")}</header>
  <main tabindex="-1"><section><h1>${vincular ? "Falta un paso" : "Entra o crea tu cuenta"}</h1><p>${
    vincular ? "Escribe un código del bot para unir tu Google con tu cuenta de RegAlert. Es solo esta vez." : "Tu cuenta es tu Telegram: no necesitas invitación ni contraseña. Si es tu primera vez, se crea al pedir el código."
  }</p>${mensaje ? `<div class="nota ambar" role="alert"><p>${esc(mensaje)}</p></div>` : ""}
  <ol><li><b>Pide tu código</b><span>Se abre Telegram. Toca <b>Iniciar</b> y el bot te lo envía.</span>${enBot("Pedir código en Telegram", codigo ? "" : "principal", "web")}</li>
  <li><b>Escríbelo aquí</b><form id="ingreso"><label class="oculto" for="codigo">Código de 8 letras y números</label><input id="codigo" name="codigo" value="${esc(codigo)}" placeholder="ABCD-EFGH" maxlength="12" autocomplete="one-time-code" autocapitalize="characters" spellcheck="false" required><button class="${codigo ? "principal" : ""}">Entrar</button></form></li></ol>${google}</section></main></div>`;
}
