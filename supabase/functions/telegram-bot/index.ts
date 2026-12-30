import { frasePorRuta, routeConsultaConIA } from "./consulta_router_ia.ts";
import { serve } from "https://deno.land/std@0.224.0/http/server.ts";
import { createClient } from "@supabase/supabase-js";
import { answerConsultaRuntime, hydrateConsultaChunks } from "./consulta_runtime.ts";
import { MODELO_DEEPSEEK } from "../_shared/deepseek.ts";
import { conRespaldo, crearIaConsulta } from "../_shared/ia_consulta.ts";
import { escapeHtml, formatConsultaAnswer } from "./negrita_html.ts";
import { formatearFecha, nombreNorma, nombrarNormas } from "./nombre_norma.ts";
import {
  avisosParaPersona,
  lineasRelaciones,
  mensajeConsulta,
  relacionesParaMensaje,
  separarCuerpo,
  textoParaAudio,
} from "./respuesta_formato.ts";
import { esOcrSinRevisar, parrafosLegibles, textoDePagina } from "./texto_legible.ts";
import { evaluarConfianza } from "../_shared/confianza.ts";
import { advertenciaVigencia, debeCambiarEstado, etiquetaVigencia } from "../_shared/vigencia.ts";
import {
  generarCodigoWeb,
  huellaCodigoWeb,
  MINUTOS_CODIGO_WEB,
  mostrarCodigoWeb,
} from "../_shared/codigo_web.ts";
import { EN_PRUEBA as WEB_EN_PRUEBA, ORIGENES as ORIGENES_WEB } from "../web-api/ajustes.ts";
import { resolverNormaPuntual } from "./norm_identity.ts";
import { avisoCodigoRepetido, avisoDePago, descripcionPoes } from "../_shared/pago_yape.ts";
import { parsearAvancePoes } from "./poes_avance.ts";
import {
  COLUMNAS_REPETIDO,
  dispararWorkflowPoes,
  elegirRepetido,
  huellaArchivo,
  POES_MAX_BYTES,
  POES_MAX_POR_DIA,
} from "../_shared/poes_entrada.ts";
import { resumenAvance } from "../web-api/vistas.ts";
import {
  construirArchivoUnico,
  construirPromptNorma,
  evaluarDependencias,
  mensajeBloqueoDependencias,
  esArchivoRevisionRequisitos,
  etiquetaPropuesta,
  marcaPropuesta,
  parsearRevisionRequisitos,
  resumenPartes,
} from "./requisitos_chatgpt.ts";
import { leerZip } from "./zip_simple.ts";
import { type ConsultaIntent, interpretConsultaIntent } from "./consulta_intent.ts";
import { esConsultaDeUltimaNormativa } from "./consulta_routing.ts";
import {
  buildThematicRetrievalPlan,
  formatEvidenceChronology,
  rankThematicEvidence,
} from "./consulta_retrieval.ts";
import {
  MAX_ARTICLE_EVIDENCE_PAGES,
  articleSearchIdentifiers,
  selectArticleEvidence,
} from "./consulta_article.ts";
import {
  buildRevisionId,
  parseManualReviewKind,
  parseManualReviewReason,
  parseRevisionId,
  parseSourceAssetId,
  validateReviewedText,
  type ManualReviewKind,
} from "./revision_manual.ts";
import {
  filterRevisionPages,
  hasPendingRevision,
  REVISION_LABELS,
  revisionReasons,
  summarizeRevisionPages,
  type RevisionPage,
  type RevisionReason,
} from "./revision_queue.ts";
import { parseSupabaseStorageObjectUrl } from "./revision_pdf_source.ts";
import { createTelegramWebhookHandler } from "./webhook_handler.ts";
import {
  calcularFechaFinPago,
  conceptoPoes,
  conceptoRecarga,
  consultasDeRecarga,
  describirCupo,
  estadoVentana,
  normalizarCodigoOperacion,
  poesIdDeConcepto,
  limiteDiarioPlan,
  NIVEL_LIMITES_DIARIOS,
  RECARGA_CONSULTAS,
  RECARGA_PRECIO,
  saldoRecarga,
  SEMANA_MS,
  suscripcionVigente,
} from "./suscripcion.ts";

const SUPABASE_URL = Deno.env.get("SUPABASE_URL") ?? "";

const SUPABASE_SERVICE_ROLE_KEY =
  Deno.env.get("SUPABASE_SERVICE_ROLE_KEY") ??
  JSON.parse(Deno.env.get("SUPABASE_SECRET_KEYS") ?? "{}").service_role ??
  "";

const TELEGRAM_BOT_TOKEN = Deno.env.get("TELEGRAM_BOT_TOKEN") ?? "";
const TELEGRAM_WEBHOOK_SECRET = Deno.env.get("TELEGRAM_WEBHOOK_SECRET") ?? "";
const BOT_ALLOWED_CHAT_IDS = Deno.env.get("BOT_ALLOWED_CHAT_IDS") ?? "";
const DEEPSEEK_API_KEY = Deno.env.get("DEEPSEEK_API_KEY") ?? "";
const IA_CONSULTA = crearIaConsulta((nombre) => Deno.env.get(nombre));
const GEMINI_API_KEY = Deno.env.get("GEMINI_API_KEY") ?? "";
const GEMINI_MODEL = "gemini-flash-latest";
const ADMIN_CHAT_IDS = Deno.env.get("ADMIN_CHAT_IDS") ?? "";
const YAPE_NUMERO = Deno.env.get("YAPE_NUMERO") ?? "";
const YAPE_TITULAR = Deno.env.get("YAPE_TITULAR") ?? "";
// Usuario de Telegram, WhatsApp o correo al que escribe un cliente con un problema de pago.
const SOPORTE_CONTACTO = Deno.env.get("SOPORTE_CONTACTO") ?? "";

// Prueba gratuita de consultas con IA: 2 por dia durante 5 dias desde que la
// persona la inicia. Las alertas de DIGEMID NO dependen de esta prueba: son
// gratis para todo el que se registra en el bot.
const PRUEBA_IA_DIAS = 5;
const PRUEBA_IA_CONSULTAS_DIA = 2;

// Tope diario que comparten la prueba y el plan gratis. Los planes pagados no
// lo gastan ni dependen de el: solo rige el cupo de cada plan.
const LIMITE_DIARIO_COMPARTIDO = 300;

// Dias que da cada pago mensual.
const DIAS_PLAN = 30;

// Duracion maxima (segundos) de nota de voz por plan: una consulta hablada
// real rara vez pasa de 20-30s, y esto evita audios larguisimos que salen
// mas caros de transcribir. Los administradores no tienen limite.
const NIVEL_LIMITE_VOZ_SEGUNDOS: Record<string, number> = {
  gratis: 10,
  basico: 30,
  consultoria: 60,
  empresarial: 120,
};

const NIVEL_PRECIOS: Record<string, number> = {
  gratis: 0,
  basico: 29,
  consultoria: 79,
  empresarial: 199,
};

// TTS de Gemini es de pago (no free tier), por eso el audio de una respuesta
// se genera solo si el usuario toca el boton "Escuchar" (nunca automatico) y
// solo esta disponible desde el plan basico en adelante, para controlar costo.
const GEMINI_TTS_MODEL = "gemini-2.5-flash-preview-tts";
const TTS_MAX_CARACTERES = 600;

const CONSULTA_SYSTEM_PROMPT = `Eres un asistente que responde preguntas sobre alertas y \
normativa de DIGEMID (Peru) usando UNICAMENTE el texto de los documentos que \
se te entregan como contexto.

Reglas estrictas:
- No inventes datos que no esten en el contexto.
- Si el contexto no contiene la respuesta, dilo explicitamente en vez de adivinar.
- POE/POES significa Procedimiento(s) Operativo(s) Estandarizado(s). Nunca asumas que se \
refiere unicamente a procedimientos de saneamiento.
- No afirmes que una norma aplica a una botica solo por mencionar un tema. \
Sustenta el alcance con el texto recuperado.
- Las palabras de proyecto o aprobacion en una pagina son solo indicios \
textuales. No clasifiques por ellas el documento completo; indica estado \
documental por verificar.
- Una fecha de registro no equivale a fecha oficial de publicacion. Si el bloque \
no tiene fecha oficial confirmada, dilo y no califiques la norma como reciente.
- Cita siempre el documento (numero de alerta o codigo de norma), su fecha y la \
PAGINA donde esta el sustento. Cada bloque del contexto indica su document_key y \
su numero de pagina.
- No reemplazas al Director Tecnico ni a la autoridad sanitaria; tu respuesta \
es informativa, no una decision regulatoria.
- La vigencia de la norma y la lectura por OCR se avisan aparte, de forma \
automatica: no agregues avisos generales sobre OCR, encabezados deformados o \
que la norma fue modificada. Si la pregunta trata de eso, o si el contexto dice \
que otra norma cambio o derogo justo el articulo consultado, explicalo en la \
respuesta. Nunca afirmes que una norma sigue vigente si el contexto no lo dice.
- Solo si el bloque usado advierte de una TABLA o FORMULA y tu respuesta se \
apoya en ella, agrega una linea final: "⚠️ Verificar con el PDF original: \
[motivo breve]".
- Para resaltar nombres de productos, numeros de alerta/norma y terminos clave, \
usa negrita en formato HTML de Telegram: <b>texto</b>. No uses markdown (**texto**).

Estructura SIEMPRE tu respuesta en este formato exacto, pensado para leerse \
rapido en un celular:

<b>[resumen de la respuesta en una sola linea, en negrita]</b>

[2 a 4 puntos de apoyo, uno por linea, cada uno empieza con "• " y tiene como \
maximo 30 palabras; en cada punto pon en <b>negrita</b> solo lo mas importante: \
quien debe cumplir, que debe hacer, plazos, montos o productos]

📌 Fuente: <b>[numero de alerta o codigo de norma]</b>, art. [numero, si aplica], \
pag. [numero de pagina] ([fecha])

[Una linea "📌 Fuente:" por cada documento usado.]

No agregues secciones adicionales ni encabezados fuera de esta estructura. El link \
oficial del documento se muestra aparte en un boton, no lo incluyas en el texto.`;

const supabase = createClient(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY);
const TELEGRAM_API = `https://api.telegram.org/bot${TELEGRAM_BOT_TOKEN}`;
type TelegramUpdate = {
  message?: {
    message_id: number;
    chat: {
      id: number | string;
      type?: string;
      first_name?: string;
      username?: string;
    };
    from?: {
      id: number | string;
      first_name?: string;
      username?: string;
    };
    text?: string;
    voice?: {
      file_id: string;
      duration?: number;
      mime_type?: string;
    };
    document?: {
      file_id: string;
      file_name?: string;
      mime_type?: string;
    };
    caption?: string;
  };
  callback_query?: {
    id: string;
    from: {
      id: number | string;
      first_name?: string;
      username?: string;
    };
    message?: {
      message_id: number;
      chat: {
        id: number | string;
        type?: string;
      };
    };
    data?: string;
  };
};

function isAllowed(chatId: string): boolean {
  if (!BOT_ALLOWED_CHAT_IDS.trim()) {
    return true;
  }

  const allowed = BOT_ALLOWED_CHAT_IDS
    .split(",")
    .map((item: string) => item.trim())
    .filter((item: string) => item.length > 0);

  return allowed.includes(chatId);
}

function isAdmin(chatId: string): boolean {
  const admins = ADMIN_CHAT_IDS
    .split(",")
    .map((item: string) => item.trim())
    .filter((item: string) => item.length > 0);

  return admins.includes(chatId);
}

function listaAdminChatIds(): string[] {
  return ADMIN_CHAT_IDS
    .split(",")
    .map((item: string) => item.trim())
    .filter((item: string) => item.length > 0);
}

const COMANDOS_WIKI: { titulo: string; admin: boolean; items: [string, string, string][] }[] = [
  { titulo: "Alertas", admin: false, items: [
    ["/ultimas", "Últimas alertas registradas.", "Para ver qué hay nuevo."],
    ["/hoy", "Alertas publicadas hoy.", "Revisión diaria."],
    ["/semana", "Alertas de esta semana.", "Resumen semanal."],
    ["/mes", "Alertas de este mes.", "Resumen mensual."],
    ["/recientes", "Alertas registradas recientemente (aunque se publicaron antes).", "Cuando no ves algo que esperabas en /hoy."],
    ["/buscar palabra", "Busca alertas por palabra clave.", "Ej.: /buscar psicotrópicos"],
    ["/detalle N", "Abre una alerta por su número.", "Cuando una lista te muestra el número."],
  ] },
  { titulo: "Normas e IA", admin: false, items: [
    ["/normas", "Últimas leyes, reglamentos y decretos registrados.", "Para ver normas nuevas."],
    ["/norma CLAVE", "Ficha y estado de una norma. Ej.: /norma RM-554-2022-MINSA", "Para saber si está vigente y qué dice."],
    ["/consulta pregunta", "Pregunta con IA; responde citando la norma o alerta fuente.", "Dudas normativas. Solo cita lo que está en la base."],
  ] },
  { titulo: "POES (manuales)", admin: false, items: [
    ["/poes", "Instrucciones para subir tu POES en PDF y recibir el análisis.", "Inicio de todo el flujo: análisis, cotización, revisión con IA, informe."],
    ["/poesavance", "Guarda el avance del checklist del informe.", "Después de marcar casillas en el HTML con «Copiar avance»."],
  ] },
  { titulo: "Cuenta", admin: false, items: [
    ["/suscribirme", "Solicita activar un plan pagado.", "Para contratar."],
    ["/recargar", "Compra consultas extra para tu plan.", "Cuando se te acaba el cupo."],
    ["/pague", "Reporta tu código de operación Yape.", "Después de pagar."],
    ["/registrarme", "Registra el nombre de tu cuenta.", "Primera vez."],
    ["/miperfil", "Tu nombre y estado de plan.", "Para ver si tu plan sigue activo."],
  ] },
  { titulo: "Ayuda", admin: false, items: [
    ["/start", "Bienvenida.", ""],
    ["/menu", "Menú principal con botones.", "Para volver al inicio."],
    ["/ayuda", "Guía larga de comandos.", ""],
    ["/comandos [grupo]", "Esta wiki: para qué sirve cada comando.", "Cuando no recuerdas un comando."],
  ] },
  { titulo: "Admin · usuarios y cobros", admin: true, items: [
    ["/web", "Código para entrar a la página web (en prueba, solo administradores).", "Para ver tus documentos desde la computadora."],
    ["/activar chat_id [nivel dias pago]", "Activa un plan pagado (sin datos, muestra botones).", "Tras confirmar un pago."],
    ["/desactivar chat_id", "Cancela la suscripción.", ""],
    ["/usuarios", "Resumen de usuarios por estado y nivel.", ""],
    ["/membresias", "Lista completa de suscripciones.", ""],
    ["/directorio", "Usuarios por estado, con recordatorio.", "Para cobrar renovaciones."],
    ["/ingresos", "Ingresos del mes por plan.", ""],
    ["/invitar", "Genera una invitación para un usuario nuevo.", ""],
    ["/renombrar", "Cambia el nombre de un usuario.", ""],
    ["/gratis", "Acceso gratis permanente a un usuario.", ""],
    ["/pagosyape", "Suma los pagos Yape reportados este mes.", ""],
    ["/saldodeepseek", "Saldo de la API de DeepSeek.", "Antes de lotes grandes de revisión con IA."],
  ] },
  { titulo: "Admin · base de normas", admin: true, items: [
    ["/normaextraer [CLAVE]", "Lanza la extracción de texto y OCR de normas pendientes (hasta 5 por vez).", "Cuando /chequeo muestra normas sin texto u OCR pendiente."],
    ["/chequeo", "Qué falta o necesita revisión y nivel de confianza de la IA y de POES.", "Empieza aquí: te dice el siguiente paso."],
    ["/normassinpdf", "Normas sin PDF confirmado.", "Para saber qué PDF subir."],
    ["/normapdf CLAVE", "Instrucciones para subir el PDF de una norma.", "Cuando falta el PDF o hay que reemplazarlo."],
    ["/normaestado [CLAVE]", "Fidelidad del texto (global o de una norma).", "Para decidir si fiarse de una norma."],
    ["/normasrevisar", "Páginas de calidad muy baja por corregir.", ""],
    ["/tablasrevisar", "Tablas sin verificar.", ""],
    ["/revision", "Bandeja guiada de revisión documental.", "Corregir páginas con ayuda de ChatGPT."],
    ["/guia", "Guía rápida del flujo de revisión.", ""],
    ["/normavigencia CLAVE", "Trazabilidad de vigencia de una norma.", ""],
    ["/derogacionespendientes [CLAVE]", "Derogaciones/modificaciones detectadas por IA por confirmar (de 15 en 15; con CLAVE, solo las que afectan a esa norma).", "Antes de revisar una norma: ej. /derogacionespendientes DS-014-2011-SA."],
    ["/reportenormas", "Reporte maestro HTML de todas las normas.", ""],
  ] },
  { titulo: "Admin · POES y requisitos", admin: true, items: [
    ["/requisitos", "Valida requisitos de la matriz uno por uno (validar/descartar/saltar).", "Solo los validados se usan en la revisión de POES."],
    ["/requisitosexportar [CLAVE] [forzar]", "Manda un paquete por norma (prompt + PDF + un solo TXT) para que ChatGPT lo revise.", "Para validar rápido: sube el TXT y el PDF a ChatGPT con el prompt y reenvía aquí el archivo _REVISADO que te devuelve."],
    ["/normasfaltantes [descartar ETIQUETA]", "Normas citadas por POES que no están en la base.", "Para saber qué cargar; descartar las que no corresponden."],
    ["/poesdiagnostico", "Comprueba que el disparo inmediato del análisis funciona.", "Si un POES demora en procesarse."],
    ["/actualizarcomandos", "Refresca el menú de comandos de Telegram.", "Después de agregar comandos."],
  ] },
];

function textoComandosWiki(esAdmin: boolean, filtro: string): string {
  const visibles = COMANDOS_WIKI.filter((g) => esAdmin || !g.admin);
  const f = filtro.trim().toLowerCase();
  if (!f) {
    return [
      "📖 <b>Wiki de comandos</b>",
      "",
      ...visibles.map((g, i) => `${i + 1}. <b>${escapeHtml(g.titulo)}</b> — ${g.items.length} comandos`),
      "",
      "Usa <code>/comandos 2</code> (número) o <code>/comandos poes</code> (palabra) para ver el detalle.",
    ].join("\n");
  }
  const numero = Number(f);
  const elegidos = Number.isInteger(numero) && numero >= 1 && numero <= visibles.length
    ? [visibles[numero - 1]]
    : visibles.filter((g) =>
      g.titulo.toLowerCase().includes(f) || g.items.some(([c, u]) => c.toLowerCase().includes(f) || u.toLowerCase().includes(f))
    );
  if (!elegidos.length) return `No encontré comandos para «${escapeHtml(filtro)}». Usa /comandos para ver los grupos.`;
  return elegidos.map((g) =>
    [`<b>${escapeHtml(g.titulo)}</b>`, ...g.items.map(([c, u, w]) =>
      `• <code>${escapeHtml(c)}</code> — ${escapeHtml(u)}${w ? ` <i>${escapeHtml(w)}</i>` : ""}`)].join("\n")
  ).join("\n\n");
}

const COMANDOS_USUARIO: { command: string; description: string }[] = [
  { command: "start", description: "Inicia el bot y muestra la bienvenida" },
  { command: "menu", description: "Menú principal con botones" },
  { command: "ayuda", description: "Guía de comandos y opciones" },
  { command: "ultimas", description: "Últimas alertas registradas" },
  { command: "hoy", description: "Alertas publicadas hoy" },
  { command: "semana", description: "Alertas publicadas esta semana" },
  { command: "mes", description: "Alertas publicadas este mes" },
  { command: "recientes", description: "Alertas registradas recientemente" },
  { command: "normas", description: "Últimas leyes, reglamentos y decretos" },
  { command: "norma", description: "Ver ficha y estado de una norma" },
  { command: "buscar", description: "Buscar alertas por palabra clave" },
  { command: "consulta", description: "Preguntar con IA citando la norma/alerta fuente" },
  { command: "suscribirme", description: "Solicitar activar un plan pagado" },
  { command: "pague", description: "Reportar tu código de operación Yape" },
  { command: "registrarme", description: "Registrar el nombre de tu cuenta" },
  { command: "miperfil", description: "Ver tu nombre y el estado de tu plan" },
  { command: "detalle", description: "Consultar una alerta por número" },
  { command: "poes", description: "Subir tu POES para análisis orientativo" },
  { command: "poesavance", description: "Guardar el avance del checklist de tu POES" },
  { command: "comandos", description: "Wiki: para qué sirve cada comando" },
];

const COMANDOS_ADMIN: { command: string; description: string }[] = [
  ...COMANDOS_USUARIO,
  { command: "web", description: "Código para entrar a la página web" },
  { command: "activar", description: "Activar un plan pagado a un usuario" },
  { command: "desactivar", description: "Cancelar la suscripción de un usuario" },
  { command: "usuarios", description: "Resumen de usuarios por estado/nivel" },
  { command: "membresias", description: "Lista completa de suscripciones" },
  { command: "directorio", description: "Usuarios por estado con recordatorio" },
  { command: "ingresos", description: "Ingresos del mes por plan" },
  { command: "invitar", description: "Generar invitación para un usuario nuevo" },
  { command: "renombrar", description: "Cambiar el nombre de un usuario" },
  { command: "gratis", description: "Dar acceso gratis permanente a un usuario" },
  { command: "pagosyape", description: "Sumar los pagos Yape reportados este mes" },
  { command: "saldodeepseek", description: "Consultar el saldo de la API DeepSeek" },
  { command: "revision", description: "Bandeja guiada de revisión documental" },
  { command: "guia", description: "Guía rápida de comandos y revisión" },
  { command: "normassinpdf", description: "Normas sin PDF confirmado" },
  { command: "normasfaltantes", description: "Normas citadas por POES que faltan en la base" },
  { command: "normaextraer", description: "Extraer texto y OCR de normas pendientes" },
  { command: "chequeo", description: "Qué falta o necesita revisión en la base y nivel de confianza" },
  { command: "poesdiagnostico", description: "Comprobar el disparo inmediato del análisis de POES" },
  { command: "requisitos", description: "Validar requisitos de la matriz de POES" },
  { command: "requisitosexportar", description: "Exportar requisitos para revisarlos con ChatGPT" },
  { command: "derogacionespendientes", description: "Revisar derogaciones/modificaciones detectadas por IA" },
  { command: "normaestado", description: "Reporte de fidelidad (global o por norma)" },
  { command: "normavigencia", description: "Cadena de trazabilidad de vigencia de una norma" },
  { command: "reportenormas", description: "Reporte maestro HTML de todas las normas" },
  { command: "actualizarcomandos", description: "Refrescar este menú de comandos" },
];

/** Registra el menu nativo "/" de Telegram: uno reducido para cualquier
 * usuario (scope default) y uno completo (usuario + admin) solo para los
 * chats de ADMIN_CHAT_IDS (scope "chat"), para no mostrarle a un usuario
 * comun comandos administrativos que no puede usar. Se llama sola al
 * arrancar la funcion (fire-and-forget) y tambien via /actualizarcomandos
 * por si la funcion sigue "tibia" desde antes del ultimo deploy. */
async function actualizarComandosTelegram(): Promise<void> {
  await telegram("setMyCommands", { commands: COMANDOS_USUARIO });

  for (const adminId of listaAdminChatIds()) {
    await telegram("setMyCommands", {
      commands: COMANDOS_ADMIN,
      scope: { type: "chat", chat_id: adminId },
    });
  }
}

const KEYBOARD_LABEL_COMMANDS: Record<string, string> = {
  "🚨 Últimas alertas": "/ultimas",
  "🔎 Buscar": "/buscar",
  "ℹ️ Ayuda": "/ayuda",
};

async function persistentKeyboard(chatId: string) {
  return {
    keyboard: [
      ["🚨 Últimas alertas", "🔎 Buscar"],
      [await consultaIaLabel(chatId), "ℹ️ Ayuda"],
    ],
    resize_keyboard: true,
    is_persistent: true,
  };
}

function mainMenu(incluirDemo = false) {
  const filas: any[] = [];

  if (incluirDemo) {
    filas.push([{ text: "🧪 Probar una consulta de ejemplo", callback_data: "demo:ejemplo" }]);
  }

  filas.push(
    [{ text: "🚨 Alertas DIGEMID", callback_data: "menu:alertas" }],
    [
      { text: "🆕 Últimas", callback_data: "alertas:ultimas" },
      { text: "📅 Hoy", callback_data: "alertas:hoy" },
    ],
    [
      { text: "📆 Semana", callback_data: "alertas:semana" },
      { text: "🕒 Recientes", callback_data: "alertas:recientes" },
    ],
    [
      { text: "🗓️ Este mes", callback_data: "alertas:mes" },
      { text: "🔎 Buscar", callback_data: "alertas:buscar_info" },
    ],
    [{ text: "📜 Últimas normativas", callback_data: "normativa:ultimas" }],
    [{ text: "💳 Ver planes", callback_data: "menu:planes" }],
    [
      { text: "🪪 Mi perfil", callback_data: "cuenta:miperfil" },
      { text: "📝 Registrarme", callback_data: "cuenta:registrarme_info" },
    ],
    [{ text: "ℹ️ Ayuda", callback_data: "menu:ayuda" }],
  );

  return { inline_keyboard: filas };
}

function alertasMenu() {
  return {
    inline_keyboard: [
      [
        { text: "🆕 Últimas 5", callback_data: "alertas:ultimas" },
        { text: "📅 Hoy", callback_data: "alertas:hoy" },
      ],
      [
        { text: "📆 Semana", callback_data: "alertas:semana" },
        { text: "🕒 Recientes", callback_data: "alertas:recientes" },
      ],
      [
        { text: "🗓️ Este mes", callback_data: "alertas:mes" },
        { text: "🔢 Por número", callback_data: "alertas:numero_info" },
      ],
      [{ text: "🔎 Buscar por palabra", callback_data: "alertas:buscar_info" }],
      [{ text: "⬅️ Volver", callback_data: "menu:principal" }],
    ],
  };
}

function planesKeyboard() {
  return {
    inline_keyboard: [
      [{ text: "Solicitar Básico — S/29/mes", callback_data: "plan:basico" }],
      [{ text: "Solicitar Consultoría — S/79/mes", callback_data: "plan:consultoria" }],
      [{ text: "Solicitar Empresarial — S/199/mes", callback_data: "plan:empresarial" }],
    ],
  };
}

const NOMBRES_PLAN: Record<string, string> = {
  basico: "Básico",
  consultoria: "Consultoría",
  empresarial: "Empresarial",
};

function trialKeyboard(nivelInteres?: string) {
  const ordenNiveles = ["basico", "consultoria", "empresarial"];
  const ordenados = nivelInteres
    ? [nivelInteres, ...ordenNiveles.filter((nivel) => nivel !== nivelInteres)]
    : ordenNiveles;

  const filas: { text: string; callback_data: string }[][] = [
    [{ text: "🎁 Empezar prueba gratuita", callback_data: "trial:iniciar" }],
  ];

  for (const nivel of ordenados) {
    const marca = nivel === nivelInteres ? "⭐ " : "";
    filas.push([
      {
        text: `💳 ${marca}${NOMBRES_PLAN[nivel]} — S/${NIVEL_PRECIOS[nivel]}/mes`,
        callback_data: `plan:${nivel}`,
      },
    ]);
  }

  return { inline_keyboard: filas };
}

const TRIAL_TEXTO =
  "🎉 <b>¡Bienvenido a RegAlert DIGEMID!</b>\n\n" +
  "✅ <b>Las alertas de DIGEMID y la normativa nueva son gratis:</b> te llegan a este chat apenas se publican, y puedes ver las últimas con /ultimas.\n\n" +
  "🤖 <b>Consultas con IA</b> (citan la norma exacta): prueba gratis con " +
  `<b>${PRUEBA_IA_CONSULTAS_DIA} consultas al día durante ${PRUEBA_IA_DIAS} días</b>. ` +
  "Después sigues recibiendo alertas y normativa gratis, y la IA queda en los planes de pago.\n\n" +
  "Elige una opción:";

const ACCESO_REQUERIDO_TEXTO =
  "🔒 <b>Las consultas con IA necesitan una prueba activa o un plan.</b>\n\n" +
  `La prueba gratuita dura <b>${PRUEBA_IA_DIAS} días con ${PRUEBA_IA_CONSULTAS_DIA} consultas al día</b>. ` +
  "Tus alertas de DIGEMID siguen llegando gratis. Elige una opción:";

const PLANES_TEXTO_CORTO =
  ["basico", "consultoria", "empresarial"]
    .map((nivel) => `• <b>${NOMBRES_PLAN[nivel]}</b> S/${NIVEL_PRECIOS[nivel]} — ${describirCupo(nivel)}`)
    .join("\n") +
  `\n\n➕ Con un plan activo puedes recargar ${RECARGA_CONSULTAS} consultas por S/${RECARGA_PRECIO}.`;

function recargaKeyboard() {
  return {
    inline_keyboard: [
      [{ text: `➕ Recargar ${RECARGA_CONSULTAS} consultas — S/${RECARGA_PRECIO}`, callback_data: "recarga:comprar" }],
      [{ text: "💳 Ver planes", callback_data: "menu:planes" }],
    ],
  };
}

async function telegram(method: string, payload: Record<string, unknown>) {
  const response = await fetch(`${TELEGRAM_API}/${method}`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    body: JSON.stringify(payload),
  });

  if (!response.ok) {
    const text = await response.text();
    throw new Error(`Telegram error ${response.status}: ${text}`);
  }

  return await response.json();
}

async function sendMessage(
  chatId: string,
  text: string,
  replyMarkup?: Record<string, unknown>,
) {
  return await telegram("sendMessage", {
    chat_id: chatId,
    text,
    parse_mode: "HTML",
    disable_web_page_preview: true,
    reply_markup: replyMarkup,
  });
}

async function editMessage(
  chatId: string,
  messageId: number,
  text: string,
  replyMarkup?: Record<string, unknown>,
) {
  return await telegram("editMessageText", {
    chat_id: chatId,
    message_id: messageId,
    text,
    parse_mode: "HTML",
    disable_web_page_preview: false,
    reply_markup: replyMarkup,
  });
}

async function getBotIdentity(): Promise<{ username: string; id: number } | null> {
  try {
    const response = await fetch(`${TELEGRAM_API}/getMe`);
    const data = await response.json();
    return data.ok ? { username: data.result.username, id: data.result.id } : null;
  } catch {
    return null;
  }
}

async function consumirInvitacion(codigo: string, chatId: string): Promise<void> {
  const { data: invitacion, error } = await supabase
    .from("digemid_bot_invitaciones")
    .select("id, telefono, nombre, estado")
    .eq("codigo", codigo)
    .maybeSingle();

  if (error || !invitacion || invitacion.estado !== "pendiente") {
    return;
  }

  await supabase
    .from("digemid_bot_invitaciones")
    .update({ estado: "usado", telegram_chat_id: chatId, used_at: new Date().toISOString() })
    .eq("id", invitacion.id);

  // Invitacion directa = caso manual: queda exenta de la prueba con limite
  // de tiempo/alertas, igual que los usuarios ya existentes antes del cambio.
  const actualizaciones: Record<string, unknown> = { plan_gratis_legado: true };
  if (invitacion.telefono) actualizaciones.telefono = invitacion.telefono;
  if (invitacion.nombre) actualizaciones.nombre = invitacion.nombre;

  await supabase
    .from("digemid_bot_usuarios")
    .update(actualizaciones)
    .eq("telegram_chat_id", chatId);

  const admins = ADMIN_CHAT_IDS
    .split(",")
    .map((item: string) => item.trim())
    .filter((item: string) => item.length > 0);

  const nombreMostrado = invitacion.nombre || "Usuario nuevo";

  for (const adminId of admins) {
    await sendMessage(
      adminId,
      `🆕 <b>Nuevo usuario registrado</b>\n\nNombre: ${escapeHtml(nombreMostrado)}\nTeléfono: ${escapeHtml(invitacion.telefono ?? "sin dato")}\nchat_id: <code>${escapeHtml(chatId)}</code>\n\nUsa <code>/activar ${escapeHtml(chatId)} nivel dias</code> para darle un plan.`,
    );
  }
}

async function answerCallback(callbackId: string) {
  return await telegram("answerCallbackQuery", {
    callback_query_id: callbackId,
  });
}

async function logConsulta(params: {
  chatId: string;
  userId?: string;
  command: string;
  queryText?: string;
  resultCount?: number;
  status: string;
  raw?: Record<string, unknown>;
}): Promise<string | null> {
  try {
    const { data } = await supabase
      .from("digemid_bot_consultas")
      .insert({
        telegram_chat_id: params.chatId,
        telegram_user_id: params.userId ?? null,
        command: params.command,
        query_text: params.queryText ?? null,
        result_count: params.resultCount ?? 0,
        status: params.status,
        raw: params.raw ?? {},
      })
      .select("id")
      .single();

    return data?.id != null ? String(data.id) : null;
  } catch (_error) {
    // No bloquea la respuesta del bot.
    return null;
  }
}

// Envuelve PCM crudo (lo que devuelve la API de Gemini TTS, sin encabezado)
// en un contenedor WAV valido, a mano: no hay ffmpeg disponible en el edge
// runtime de Deno, y un header WAV son solo 44 bytes fijos.
function pcmAWav(pcm: Uint8Array, sampleRate = 24000, canales = 1, bitsPorMuestra = 16): Uint8Array {
  const blockAlign = (canales * bitsPorMuestra) / 8;
  const byteRate = sampleRate * blockAlign;
  const buffer = new ArrayBuffer(44 + pcm.length);
  const view = new DataView(buffer);

  const escribirTexto = (offset: number, texto: string) => {
    for (let i = 0; i < texto.length; i++) view.setUint8(offset + i, texto.charCodeAt(i));
  };

  escribirTexto(0, "RIFF");
  view.setUint32(4, 36 + pcm.length, true);
  escribirTexto(8, "WAVE");
  escribirTexto(12, "fmt ");
  view.setUint32(16, 16, true);
  view.setUint16(20, 1, true);
  view.setUint16(22, canales, true);
  view.setUint32(24, sampleRate, true);
  view.setUint32(28, byteRate, true);
  view.setUint16(32, blockAlign, true);
  view.setUint16(34, bitsPorMuestra, true);
  escribirTexto(36, "data");
  view.setUint32(40, pcm.length, true);
  new Uint8Array(buffer, 44).set(pcm);

  return new Uint8Array(buffer);
}

async function generarAudioRespuesta(texto: string): Promise<Uint8Array> {
  const textoRecortado = texto.length > TTS_MAX_CARACTERES
    ? texto.slice(0, TTS_MAX_CARACTERES) + "..."
    : texto;

  const response = await fetch(
    `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_TTS_MODEL}:generateContent?key=${GEMINI_API_KEY}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        contents: [{ parts: [{ text: textoRecortado }] }],
        generationConfig: {
          responseModalities: ["AUDIO"],
          speechConfig: {
            voiceConfig: { prebuiltVoiceConfig: { voiceName: "Kore" } },
          },
        },
      }),
    },
  );

  if (!response.ok) {
    throw new Error(`Gemini TTS error ${response.status}: ${await response.text()}`);
  }

  const data = await response.json();
  const base64Audio = data?.candidates?.[0]?.content?.parts?.[0]?.inlineData?.data;

  if (!base64Audio) {
    throw new Error("Gemini TTS no devolvió audio");
  }

  const pcmBytes = Uint8Array.from(atob(base64Audio), (c) => c.charCodeAt(0));
  return pcmAWav(pcmBytes);
}

async function enviarAudioRespuesta(chatId: string, wavBytes: Uint8Array, caption: string): Promise<void> {
  const formData = new FormData();
  formData.append("chat_id", chatId);
  formData.append("caption", caption);
  formData.append("audio", new Blob([wavBytes.buffer as ArrayBuffer], { type: "audio/wav" }), "respuesta.wav");

  const response = await fetch(`${TELEGRAM_API}/sendAudio`, {
    method: "POST",
    body: formData,
  });

  if (!response.ok) {
    throw new Error(`Telegram sendAudio error ${response.status}: ${await response.text()}`);
  }
}

async function enviarDocumentoTexto(
  chatId: string,
  contenido: string,
  nombreArchivo: string,
  mimeType: string,
  caption?: string,
): Promise<void> {
  const formData = new FormData();
  formData.append("chat_id", chatId);
  if (caption) formData.append("caption", caption);
  formData.append("document", new Blob([contenido], { type: mimeType }), nombreArchivo);

  const response = await fetch(`${TELEGRAM_API}/sendDocument`, {
    method: "POST",
    body: formData,
  });

  if (!response.ok) {
    throw new Error(`Telegram sendDocument error ${response.status}: ${await response.text()}`);
  }
}


async function enviarDocumentoBytes(
  chatId: string,
  bytes: Uint8Array,
  nombreArchivo: string,
  mimeType: string,
  caption?: string,
): Promise<void> {
  const formData = new FormData();
  formData.append("chat_id", chatId);
  if (caption) formData.append("caption", caption);
  formData.append(
    "document",
    new Blob([bytes.buffer as ArrayBuffer], { type: mimeType }),
    nombreArchivo,
  );

  const response = await fetch(`${TELEGRAM_API}/sendDocument`, {
    method: "POST",
    body: formData,
  });

  if (!response.ok) {
    throw new Error(`Telegram sendDocument error ${response.status}: ${await response.text()}`);
  }
}

async function descargarPdfRevision(pdfUrl: string): Promise<Uint8Array> {
  const storageRef = parseSupabaseStorageObjectUrl(pdfUrl, SUPABASE_URL);

  if (storageRef) {
    const { data, error } = await supabase.storage
      .from(storageRef.bucket)
      .download(storageRef.path);

    if (error || !data) {
      throw new Error(
        `No pude descargar el PDF desde Storage: ${error?.message ?? "sin datos"}`,
      );
    }

    return new Uint8Array(await data.arrayBuffer());
  }

  const response = await fetch(pdfUrl);
  if (!response.ok) {
    throw new Error(`No pude descargar el PDF oficial (${response.status}).`);
  }

  return new Uint8Array(await response.arrayBuffer());
}


async function descargarPdfRevisionNorma(norma: {
  pdf_url?: string | null;
  file_storage_path?: string | null;
}): Promise<Uint8Array> {
  if (norma.file_storage_path) {
    const { data, error } = await supabase.storage
      .from(NORMATIVA_STORAGE_BUCKET)
      .download(norma.file_storage_path);

    if (!error && data) {
      return new Uint8Array(await data.arrayBuffer());
    }

    console.warn(
      "REVISION_STORAGE_FALLBACK:",
      norma.file_storage_path,
      error?.message ?? "sin datos",
    );
  }

  if (norma.pdf_url) {
    return await descargarPdfRevision(norma.pdf_url);
  }

  throw new Error("La norma no tiene PDF archivado ni URL de respaldo.");
}


const UMBRAL_BAJA_CALIDAD_NORMA = 0.5;

async function getPaginasBajaCalidad(documentKey: string) {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, pdf_url")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) return null;

  const { data: paginas } = await supabase
    .from("digemid_norma_paginas")
    .select("id, page_number, source_asset_id, quality_score, extraction_method, ocr_confidence, ocr_used, posible_formula, posible_grafico, es_formulario_anexo, revisado_manual, text_normalized, text_raw, has_tables, tabla_verificada")
    .eq("norma_id", norma.id)
    .lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA)
    .eq("revisado_manual", false)
    .order("page_number");

  return { norma, paginas: paginas ?? [] };
}

/** Igual que getPaginasBajaCalidad pero para paginas con tablas detectadas
 * cuya correspondencia fila-columna nadie confirmo contra el PDF: el texto
 * puede tener quality_score alto (es legible) y aun asi tener una tabla con
 * columnas mal asignadas, como se confirmo a mano en DS-13-2022. */
async function getPaginasConTablas(documentKey: string) {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, pdf_url")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) return null;

  const { data: paginas } = await supabase
    .from("digemid_norma_paginas")
    .select("id, page_number, source_asset_id, quality_score, extraction_method, ocr_confidence, ocr_used, posible_formula, posible_grafico, es_formulario_anexo, revisado_manual, text_normalized, text_raw, has_tables, tabla_verificada")
    .eq("norma_id", norma.id)
    .eq("has_tables", true)
    .eq("tabla_verificada", false)
    .order("page_number");

  return { norma, paginas: paginas ?? [] };
}

/** Igual que getPaginasBajaCalidad/getPaginasConTablas pero SIN filtrar por
 * calidad, revisado_manual ni tablas: trae todas las paginas de la norma.
 * getPaginasBajaCalidad/getPaginasConTablas solo muestran lo que el propio
 * sistema marco como sospechoso; esto es para cuando un admin quiere
 * revisar con calma un documento puntual (ej. recien detectado, sin ningun
 * historial de revision todavia) aunque nada haya saltado como "de baja
 * calidad" -una calidad alta no es lo mismo que verificado por una persona. */
async function getTodasLasPaginas(documentKey: string) {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, pdf_url")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) return null;

  const { data: paginas } = await supabase
    .from("digemid_norma_paginas")
    .select("id, page_number, source_asset_id, quality_score, extraction_method, ocr_confidence, ocr_used, posible_formula, posible_grafico, es_formulario_anexo, revisado_manual, text_normalized, text_raw, has_tables, tabla_verificada")
    .eq("norma_id", norma.id)
    .order("page_number");

  return { norma, paginas: paginas ?? [] };
}


const REVISION_REASON_EMOJI: Record<RevisionReason, string> = {
  texto: "📝",
  tabla: "📊",
  formula: "🧮",
  grafico: "🖼️",
  anexo: "📑",
};

async function getRevisionNormaById(normaId: string) {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, pdf_url, file_storage_path, drive_file_url")
    .eq("id", normaId)
    .maybeSingle();

  if (!norma) return null;

  const { data: paginas, error } = await supabase
    .from("digemid_norma_paginas")
    .select("id, page_number, source_asset_id, quality_score, extraction_method, ocr_confidence, ocr_used, posible_formula, posible_grafico, es_formulario_anexo, revisado_manual, text_normalized, text_raw, has_tables, tabla_verificada")
    .eq("norma_id", norma.id)
    .order("page_number");

  if (error) throw error;
  return { norma, paginas: paginas ?? [] };
}

function paginasPorMotivo(paginas: any[], reason: RevisionReason): number[] {
  return filterRevisionPages(paginas, reason, UMBRAL_BAJA_CALIDAD_NORMA)
    .map((p) => Number(p.page_number))
    .filter((n) => Number.isFinite(n));
}

function formatPaginasCompactas(nums: number[]): string {
  if (!nums.length) return "—";
  const shown = nums.slice(0, 12).join(", ");
  return nums.length > 12 ? `${shown}… (+${nums.length - 12})` : shown;
}

async function enviarDetalleRevisionNorma(chatId: string, normaId: string) {
  const resultado = await getRevisionNormaById(normaId);
  if (!resultado) {
    return await sendMessage(chatId, "⚠️ No encontré esa norma.");
  }

  const { norma, paginas } = resultado;
  const resumen = summarizeRevisionPages(paginas, UMBRAL_BAJA_CALIDAD_NORMA);
  const pendientes = Object.values(resumen).reduce((a, b) => a + b, 0);

  if (!pendientes) {
    return await sendMessage(
      chatId,
      `✅ <b>${escapeHtml(norma.document_key)}</b> no tiene revisiones pendientes detectadas.`,
      { inline_keyboard: [[{ text: "⬅️ Volver a revisión", callback_data: "rev:home" }]] },
    );
  }

  const lineas = [
    `📚 <b>${escapeHtml(norma.document_key)}</b>`,
    norma.titulo ? escapeHtml(norma.titulo) : "",
    "",
    "El sistema detectó estas páginas para revisar:",
  ].filter(Boolean);

  for (const reason of ["texto", "tabla", "formula", "grafico", "anexo"] as RevisionReason[]) {
    if (!resumen[reason]) continue;
    lineas.push(
      `${REVISION_REASON_EMOJI[reason]} <b>${REVISION_LABELS[reason]}</b>: ${resumen[reason]} página(s) — ${formatPaginasCompactas(paginasPorMotivo(paginas, reason))}`,
    );
  }

  lineas.push(
    "",
    "Toca el tipo de observación y luego una página. El bot enviará el PDF archivado completo y un TXT únicamente para esa página.",
  );

  const botones: { text: string; callback_data: string }[][] = [];
  for (const reason of ["texto", "tabla", "formula", "grafico", "anexo"] as RevisionReason[]) {
    if (!resumen[reason]) continue;
    botones.push([{
      text: `${REVISION_REASON_EMOJI[reason]} Revisar ${REVISION_LABELS[reason]} (${resumen[reason]})`,
      callback_data: `rev:t:${reason}:${norma.id}`,
    }]);
  }
  botones.push([{ text: "⬅️ Volver", callback_data: "rev:home" }]);

  return await sendMessage(chatId, lineas.join("\n"), { inline_keyboard: botones });
}

async function enviarBandejaRevision(chatId: string) {
  const { data: paginas, error } = await supabase
    .from("digemid_norma_paginas")
    .select("norma_id, page_number, quality_score, revisado_manual, has_tables, tabla_verificada, posible_formula, posible_grafico, es_formulario_anexo, digemid_normas(id, document_key, titulo)")
    .order("norma_id")
    .order("page_number")
    .limit(1000);

  if (error) {
    return await sendMessage(chatId, `⚠️ Error al consultar la revisión documental: ${escapeHtml(error.message)}`);
  }

  type RevisionNormaGroup = {
    documentKey: string;
    titulo: string;
    pages: RevisionPage[];
  };

  const porNorma = new Map<string, RevisionNormaGroup>();
  for (const p of (paginas ?? []) as any[]) {
    const page: RevisionPage = {
      page_number: Number(p.page_number),
      quality_score: p.quality_score,
      revisado_manual: p.revisado_manual,
      has_tables: p.has_tables,
      tabla_verificada: p.tabla_verificada,
      posible_formula: p.posible_formula,
      posible_grafico: p.posible_grafico,
      es_formulario_anexo: p.es_formulario_anexo,
    };

    if (!hasPendingRevision(page, UMBRAL_BAJA_CALIDAD_NORMA)) continue;

    const normaId = String(p.norma_id ?? p.digemid_normas?.id ?? "");
    if (!normaId) continue;

    let current = porNorma.get(normaId);
    if (!current) {
      current = {
        documentKey: p.digemid_normas?.document_key ?? "?",
        titulo: p.digemid_normas?.titulo ?? "",
        pages: [],
      };
      porNorma.set(normaId, current);
    }

    current.pages.push(page);
  }

  if (!porNorma.size) {
    return await sendMessage(
      chatId,
      "✅ <b>Revisión documental al día.</b>\n\nNo hay páginas detectadas como pendientes de texto, tablas, fórmulas, gráficos o anexos.",
    );
  }

  const lineas = [
    "📚 <b>Revisión documental</b>",
    "",
    "Toca una norma. El bot te dirá exactamente qué páginas necesitan revisión y por qué.",
    "",
    `Normas pendientes: <b>${porNorma.size}</b>`,
  ];

  const botones = [...porNorma.entries()].slice(0, 30).map(([normaId, info]) => {
    const resumen = summarizeRevisionPages(info.pages, UMBRAL_BAJA_CALIDAD_NORMA);
    const totalRazones = Object.values(resumen).reduce((a, b) => a + b, 0);
    return [{
      text: `${info.documentKey} — ${totalRazones} pendiente(s)`,
      callback_data: `rev:n:${normaId}`,
    }];
  });

  return await sendMessage(chatId, lineas.join("\n"), { inline_keyboard: botones });
}

function instruccionRevisionPorMotivo(reason: RevisionReason): string {
  if (reason === "tabla") {
    return "Reconstruye fielmente encabezados, filas, columnas, celdas y notas visibles. No completes valores ausentes ni deduzcas datos.";
  }
  if (reason === "formula") {
    return "Conserva exactamente símbolos, operadores, agrupaciones, fracciones, subíndices y superíndices. No simplifiques ni interpretes la fórmula.";
  }
  if (reason === "grafico") {
    return "Transcribe títulos, ejes, rótulos, leyendas, valores y relaciones visibles. No inventes ni deduzcas información que no aparezca en el gráfico.";
  }
  if (reason === "anexo") {
    return "Conserva títulos, campos, casillas, instrucciones, firmas, fechas y estructura visible del anexo o formulario.";
  }
  return "Corrige únicamente la transcripción comparando con el PDF. No resumas, no interpretes y no agregues contenido.";
}

async function enviarPaqueteRevisionPagina(
  chatId: string,
  normaId: string,
  reason: RevisionReason,
  pageNumber: number,
) {
  const resultado = await getRevisionNormaById(normaId);
  if (!resultado) return await sendMessage(chatId, "⚠️ No encontré esa norma.");

  const { norma, paginas } = resultado;
  const candidatas = filterRevisionPages(
    paginas,
    reason,
    UMBRAL_BAJA_CALIDAD_NORMA,
  );
  const pagina = candidatas.find((p: any) => Number(p.page_number) === pageNumber);

  if (!pagina) {
    return await sendMessage(
      chatId,
      `✅ La página ${pageNumber} ya no está pendiente por <b>${escapeHtml(REVISION_LABELS[reason])}</b>.`,
      { inline_keyboard: [[{ text: "⬅️ Volver a la norma", callback_data: `rev:n:${normaId}` }]] },
    );
  }

  if (!norma.file_storage_path && !norma.pdf_url) {
    return await sendMessage(
      chatId,
      `⚠️ <b>${escapeHtml(norma.document_key)}</b> no tiene PDF archivado ni URL de respaldo. No iniciaré la revisión sin el documento.`,
    );
  }

  const revisionId = buildRevisionId(norma.document_key, pageNumber, reason);

  try {
    const pdfOriginal = await descargarPdfRevisionNorma(norma);
    await enviarDocumentoBytes(
      chatId,
      pdfOriginal,
      `${norma.document_key}__oficial.pdf`,
      "application/pdf",
      `📄 PDF oficial completo — ${norma.document_key}\nRevisar únicamente página: ${pageNumber}\nREVISION_ID: ${revisionId}`,
    );
  } catch (error) {
    console.error("REVISION_ORIGINAL_PDF_ERROR:", error);
    return await sendMessage(
      chatId,
      "⚠️ No pude obtener el PDF fuente. No iniciaré la revisión sin el documento original archivado.",
    );
  }

  const tipoRevision: ManualReviewKind = reason === "tabla" ? "tabla" : "contenido";
  const plantilla = construirPlantillaTxtRevision(
    norma.document_key,
    [pagina],
    tipoRevision,
    reason,
    revisionId,
  );

  await enviarDocumentoTexto(
    chatId,
    plantilla,
    `revision_${reason}_${norma.document_key}_p${pageNumber}.txt`,
    "text/plain",
    `✏️ ${REVISION_LABELS[reason]} — página ${pageNumber} — ${revisionId}`,
  );

  return await sendMessage(
    chatId,
    `${REVISION_REASON_EMOJI[reason]} <b>Paquete de revisión</b>\n\n` +
      `Norma: <b>${escapeHtml(norma.document_key)}</b>\n` +
      `Página: <b>${pageNumber}</b>\n` +
      `Tipo: <b>${escapeHtml(REVISION_LABELS[reason])}</b>\n` +
      `ID: <code>${escapeHtml(revisionId)}</code>\n\n` +
      `📌 <b>En ChatGPT:</b>\n${escapeHtml(instruccionRevisionPorMotivo(reason))}\n\n` +
      "Sube el PDF y el TXT juntos. Devuelve únicamente el TXT corregido y reenvíalo a este bot. El nombre del archivo puede cambiar: RegAlert lo identifica por REVISION_ID.",
    {
      inline_keyboard: [[
        { text: "⬅️ Volver a pendientes", callback_data: `rev:n:${normaId}` },
      ]],
    },
  );
}

async function enviarRevisionPorMotivo(
  chatId: string,
  normaId: string,
  reason: RevisionReason,
) {
  const resultado = await getRevisionNormaById(normaId);
  if (!resultado) return await sendMessage(chatId, "⚠️ No encontré esa norma.");

  const { norma, paginas } = resultado;
  const seleccionadas = filterRevisionPages(
    paginas,
    reason,
    UMBRAL_BAJA_CALIDAD_NORMA,
  );

  if (!seleccionadas.length) {
    return await sendMessage(
      chatId,
      `✅ Ya no hay páginas pendientes por <b>${escapeHtml(REVISION_LABELS[reason])}</b> en ${escapeHtml(norma.document_key)}.`,
    );
  }

  if (seleccionadas.length === 1) {
    return await enviarPaqueteRevisionPagina(
      chatId,
      normaId,
      reason,
      Number(seleccionadas[0].page_number),
    );
  }

  const botones = seleccionadas.slice(0, 30).map((p: any) => [{
    text: `${REVISION_REASON_EMOJI[reason]} Página ${p.page_number}`,
    callback_data: `rev:p:${reason}:${normaId}:${p.page_number}`,
  }]);
  botones.push([{ text: "⬅️ Volver a la norma", callback_data: `rev:n:${normaId}` }]);

  return await sendMessage(
    chatId,
    `${REVISION_REASON_EMOJI[reason]} <b>${escapeHtml(REVISION_LABELS[reason])}</b> — ${escapeHtml(norma.document_key)}\n\n` +
      "Selecciona una página. Cada revisión se trabaja por separado para reducir errores.",
    { inline_keyboard: botones },
  );
}

/** Parte una fila Markdown "| a | b |" en sus celdas, sin partir por un
 * pipe escapado ("\|") que pueda venir dentro del texto de una celda. */
function partirFilaMarkdown(linea: string): string[] {
  const celdas = linea.trim().split(/(?<!\\)\|/).map((c) => c.trim());
  if (celdas.length && celdas[0] === "") celdas.shift();
  if (celdas.length && celdas[celdas.length - 1] === "") celdas.pop();
  return celdas;
}

function esFilaSeparadoraMarkdown(celdas: string[]): boolean {
  return celdas.length > 0 && celdas.every((c) => /^:?-{2,}:?$/.test(c));
}

/** Etiqueta legible de una columna para el formato editable: usa el texto
 * del encabezado, o "Columna N" si venia vacio (columnas sin titulo son
 * comunes en las normas, ej. la 2da columna de varias tablas de DS-13-2022). */
function etiquetaColumna(header: string, indice: number): string {
  const limpio = header.trim();
  return limpio || `Columna ${indice + 1}`;
}

const ANCHO_MAX_COLUMNA_VISTA_PREVIA = 28;

/** Envuelve un texto a lineas de a lo sumo `ancho` caracteres, cortando por
 * palabra completa (nunca a la mitad de una palabra). */
function envolverTexto(texto: string, ancho: number): string[] {
  const palabras = texto.split(/\s+/).filter(Boolean);
  const lineas: string[] = [];
  let actual = "";

  for (const palabra of palabras) {
    const candidato = actual ? `${actual} ${palabra}` : palabra;
    if (candidato.length > ancho && actual) {
      lineas.push(actual);
      actual = palabra;
    } else {
      actual = candidato;
    }
  }
  if (actual) lineas.push(actual);
  return lineas.length ? lineas : [""];
}

/** Grilla de SOLO LECTURA con columnas siempre alineadas: cada celda se
 * envuelve (word-wrap) a un ancho fijo por columna, ocupando varias lineas
 * fisicas si hace falta, con las demas columnas de esa fila acolchadas en
 * blanco en las lineas de continuacion. A diferencia del acolchado sin
 * limite (PR #39), el ancho tope por columna mantiene cada linea corta, asi
 * que no depende de que el editor evite el word-wrap propio. Es solo para
 * que el admin UBIQUE visualmente los datos antes de editar en el bloque
 * "===== TABLA N =====" de abajo — no se vuelve a leer al reconstruir. */
function tablaAGrillaAlineada(filas: string[][], indiceSeparador: number): string[] {
  const nColumnas = filas[indiceSeparador - 1].length;
  const anchos = Array.from({ length: nColumnas }, (_, col) => {
    const max = Math.max(3, ...filas.map((f) => (f[col] ?? "").length));
    return Math.min(max, ANCHO_MAX_COLUMNA_VISTA_PREVIA);
  });

  const filaAGrilla = (fila: string[]): string[] => {
    const celdasEnvueltas = fila.map((c, i) => envolverTexto(c ?? "", anchos[i]));
    const maxLineas = Math.max(...celdasEnvueltas.map((c) => c.length));
    const lineasFila: string[] = [];
    for (let l = 0; l < maxLineas; l++) {
      const partes = celdasEnvueltas.map((c, i) => (c[l] ?? "").padEnd(anchos[i]));
      lineasFila.push("| " + partes.join(" | ") + " |");
    }
    return lineasFila;
  };

  const resultado: string[] = [];
  resultado.push(...filaAGrilla(filas[indiceSeparador - 1]));
  resultado.push("| " + anchos.map((a) => "-".repeat(a)).join(" | ") + " |");
  for (const fila of filas.slice(indiceSeparador + 1)) {
    resultado.push(...filaAGrilla(fila));
  }
  return resultado;
}

/** Convierte una tabla ya partida en filas a: (1) una vista previa de solo
 * lectura con columnas alineadas de verdad (envueltas a ancho fijo, para
 * que el admin ubique visualmente cada dato), seguida de (2) el formato
 * editable "Etiqueta: valor" por fila. Ningun acolchado con espacios puede
 * verse bien en un editor de texto que envuelve lineas largas (confirmado
 * por el usuario), asi que la parte que de verdad se edita usa un campo por
 * linea, que nunca se desalinea sin importar el ancho de la celda ni del
 * editor; la grilla de arriba es solo para lectura, se regenera cada vez y
 * se descarta al reconstruir (reconstruirTablasDesdeTextoEditable). */
function tablaATextoEditable(filas: string[][], indiceSeparador: number, numeroTabla: number): string[] {
  const encabezados = filas[indiceSeparador - 1].map((h, i) => etiquetaColumna(h, i));
  const cuerpo = filas.slice(indiceSeparador + 1);

  const lineas: string[] = [
    `----- VISTA PREVIA TABLA ${numeroTabla} (solo para ubicar los datos; NO la edites, no se guarda) -----`,
    ...tablaAGrillaAlineada(filas, indiceSeparador),
    `----- FIN VISTA PREVIA TABLA ${numeroTabla} -----`,
    "",
    `===== TABLA ${numeroTabla} (edita solo el texto despues de ":" en cada linea; no cambies las etiquetas ni las lineas "=====") =====`,
  ];

  cuerpo.forEach((fila, idx) => {
    lineas.push(`-- Fila ${idx + 1} --`);
    encabezados.forEach((etiqueta, col) => {
      lineas.push(`${etiqueta}: ${fila[col] ?? ""}`);
    });
  });

  lineas.push(`===== FIN TABLA ${numeroTabla} =====`);
  return lineas;
}

/** Reemplaza cada bloque "| ... |" de tabla real en el texto de una pagina
 * por su version en formato editable (tablaATextoEditable). El texto que no
 * es tabla queda intacto. Usada al armar la plantilla .txt que ve el admin. */
function convertirTablasATextoEditable(texto: string): string {
  const lineas = texto.split("\n");
  const resultado: string[] = [];
  let numeroTabla = 0;
  let i = 0;

  while (i < lineas.length) {
    if (!lineas[i].trim().startsWith("|")) {
      resultado.push(lineas[i]);
      i++;
      continue;
    }

    const inicioBloque = i;
    while (i < lineas.length && lineas[i].trim().startsWith("|")) i++;
    const bloque = lineas.slice(inicioBloque, i);

    const filas = bloque.map(partirFilaMarkdown);
    const nColumnas = Math.max(...filas.map((f) => f.length));
    const indiceSeparador = filas.findIndex((f) => esFilaSeparadoraMarkdown(f));

    if (bloque.length < 2 || nColumnas < 2 || indiceSeparador === -1) {
      resultado.push(...bloque);
      continue;
    }

    for (const fila of filas) while (fila.length < nColumnas) fila.push("");
    numeroTabla++;
    resultado.push(...tablaATextoEditable(filas, indiceSeparador, numeroTabla));
  }

  return resultado.join("\n");
}

/** Parsea UN bloque "===== TABLA N ... =====" .. "===== FIN TABLA N ====="
 * (ambas lineas incluidas) de vuelta a filas de tabla Markdown ("| a | b |").
 * Devuelve null si el bloque quedo con un formato irreconocible (por si el
 * admin borro alguna etiqueta o marca por error), para que quien lo llama
 * decida como degradar sin perder informacion. */
function textoEditableATablaMarkdown(lineasBloque: string[]): string[] | null {
  if (lineasBloque.length < 3) return null;

  const filasBody: string[][] = [];
  let etiquetas: string[] = [];
  let filaActual: Map<string, string> | null = null;
  let ordenEtiquetas: string[] = [];

  const cerrarFila = () => {
    if (!filaActual) return;
    if (!etiquetas.length) etiquetas = ordenEtiquetas.slice();
    const fila = filaActual;
    filasBody.push(etiquetas.map((e) => fila.get(e) ?? ""));
    filaActual = null;
  };

  for (let i = 1; i < lineasBloque.length - 1; i++) {
    const linea = lineasBloque[i];

    if (/^--\s*Fila\s+\d+\s*--\s*$/.test(linea.trim())) {
      cerrarFila();
      filaActual = new Map();
      ordenEtiquetas = [];
      continue;
    }

    const match = linea.match(/^(.+?):\s?(.*)$/);
    if (match && filaActual) {
      const [, etiqueta, valor] = match;
      filaActual.set(etiqueta, valor);
      ordenEtiquetas.push(etiqueta);
    }
  }
  cerrarFila();

  if (!etiquetas.length || !filasBody.length) return null;

  const escaparCelda = (v: string) => v.replace(/\|/g, "\\|");
  const filaMarkdown = (celdas: string[]) => "| " + celdas.map(escaparCelda).join(" | ") + " |";

  return [
    filaMarkdown(etiquetas),
    "| " + etiquetas.map(() => "---").join(" | ") + " |",
    ...filasBody.map(filaMarkdown),
  ];
}

/** Recorre el texto corregido que un admin reenvio y reconstruye cualquier
 * bloque "===== TABLA N ... =====" en tabla Markdown de nuevo, para que lo
 * que se guarda en Supabase (y usa /consulta) siga siendo Markdown limpio de
 * una fila por linea, sin importar el formato editable que vio el admin. Si
 * un bloque no se puede interpretar, se deja tal cual (no se pierde texto),
 * aunque queden visibles las marcas "=====". */
function reconstruirTablasDesdeTextoEditable(texto: string): string {
  const lineas = texto.split("\n");
  const resultado: string[] = [];
  let i = 0;

  while (i < lineas.length) {
    // La vista previa es solo de lectura: se descarta entera (editada o no)
    // en vez de guardarla, para no duplicar la tabla dentro del texto final.
    const inicioVistaPrevia = lineas[i].trim().match(/^-----\s*VISTA PREVIA TABLA\s+(\d+)\b.*-----\s*$/);
    if (inicioVistaPrevia) {
      const numeroVista = inicioVistaPrevia[1];
      const finVistaRegex = new RegExp(`^-----\\s*FIN VISTA PREVIA TABLA\\s+${numeroVista}\\s*-----\\s*$`);
      let k = i + 1;
      while (k < lineas.length && !finVistaRegex.test(lineas[k].trim())) k++;
      if (k < lineas.length) {
        i = k + 1;
        if (i < lineas.length && lineas[i].trim() === "") i++;
        continue;
      }
      // No se encontro el cierre de la vista previa: se deja tal cual para
      // no perder texto, aunque queden las marcas visibles.
      resultado.push(lineas[i]);
      i++;
      continue;
    }

    const inicioMatch = lineas[i].trim().match(/^=====\s*TABLA\s+(\d+)\b.*=====\s*$/);
    if (!inicioMatch) {
      resultado.push(lineas[i]);
      i++;
      continue;
    }

    const numero = inicioMatch[1];
    const finRegex = new RegExp(`^=====\\s*FIN TABLA\\s+${numero}\\s*=====\\s*$`);
    const inicioBloque = i;
    let j = i + 1;
    while (j < lineas.length && !finRegex.test(lineas[j].trim())) j++;

    if (j >= lineas.length) {
      resultado.push(lineas[i]);
      i++;
      continue;
    }

    const bloque = lineas.slice(inicioBloque, j + 1);
    const filasMarkdown = textoEditableATablaMarkdown(bloque);
    resultado.push(...(filasMarkdown ?? bloque));
    i = j + 1;
  }

  return resultado.join("\n");
}

/** Arma un <table> HTML real (no texto con pipes) a partir de las filas ya
 * partidas de un bloque Markdown. En un navegador la alineacion de columnas
 * la hace el motor de layout, no espacios contados a mano, asi que no
 * depende de que el visor evite el salto de linea (a diferencia de un
 * archivo de texto plano, donde ningun acolchado con espacios se sostiene
 * si el editor envuelve lineas largas). */
function bloqueTablaAHtml(filas: string[][], indiceSeparador: number): string {
  const filasEncabezado = filas.slice(0, indiceSeparador);
  const filasCuerpo = filas.slice(indiceSeparador + 1);

  const filaHtml = (celdas: string[], etiqueta: "th" | "td") =>
    "<tr>" + celdas.map((c) => `<${etiqueta}>${escapeHtml(c)}</${etiqueta}>`).join("") + "</tr>";

  return (
    `<table class="tabla-extraida">` +
    `<thead>${filasEncabezado.map((f) => filaHtml(f, "th")).join("")}</thead>` +
    `<tbody>${filasCuerpo.map((f) => filaHtml(f, "td")).join("")}</tbody>` +
    `</table>`
  );
}

/** Recorre el texto de una pagina y, cada vez que encuentra un bloque
 * Markdown "| ... |" que parece tabla real, lo reemplaza por un <table>
 * HTML; el resto del texto queda como <pre> normal. */
function renderTextoConTablasHtml(
  texto: string,
  renderTexto: (t: string) => string = (t) => `<pre>${escapeHtml(t)}</pre>`,
): string {
  const lineas = texto.split("\n");
  const partes: string[] = [];
  let bufferTexto: string[] = [];
  let i = 0;

  const flushTexto = () => {
    if (bufferTexto.length) {
      partes.push(renderTexto(bufferTexto.join("\n")));
      bufferTexto = [];
    }
  };

  while (i < lineas.length) {
    if (!lineas[i].trim().startsWith("|")) {
      bufferTexto.push(lineas[i]);
      i++;
      continue;
    }

    const inicioBloque = i;
    while (i < lineas.length && lineas[i].trim().startsWith("|")) i++;
    const bloque = lineas.slice(inicioBloque, i);

    const filas = bloque.map(partirFilaMarkdown);
    const nColumnas = Math.max(...filas.map((f) => f.length));
    const indiceSeparador = filas.findIndex((f) => esFilaSeparadoraMarkdown(f));

    if (bloque.length < 2 || nColumnas < 2 || indiceSeparador === -1) {
      bufferTexto.push(...bloque);
      continue;
    }

    flushTexto();
    for (const fila of filas) while (fila.length < nColumnas) fila.push("");
    partes.push(bloqueTablaAHtml(filas, indiceSeparador));
  }

  flushTexto();
  return partes.join("\n");
}

function construirReporteHtmlRevision(norma: any, paginas: any[]): string {
  const filas = paginas
    .map((p) => {
      const motivo = [
        `método: ${escapeHtml(p.extraction_method ?? "?")}`,
        p.ocr_confidence != null ? `confianza OCR: ${p.ocr_confidence}` : null,
        p.posible_formula ? "posible fórmula/notación técnica" : null,
      ].filter(Boolean).join(" · ");

      const muestra = renderTextoConTablasHtml(p.text_normalized ?? p.text_raw ?? "");

      return `
        <tr>
          <td>${p.page_number}</td>
          <td>${p.quality_score}</td>
          <td>${motivo}</td>
          <td>${muestra}</td>
        </tr>`;
    })
    .join("\n");

  return `<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Revisión — ${escapeHtml(norma.document_key)}</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem; color: #1a1a1a; }
  h1 { font-size: 1.3rem; }
  table { border-collapse: collapse; width: 100%; margin-top: 1rem; }
  th, td { border: 1px solid #ccc; padding: 0.5rem; vertical-align: top; text-align: left; }
  th { background: #f0f0f0; }
  pre { white-space: pre-wrap; word-break: break-word; margin: 0; font-size: 0.85rem; }
  .nota { background: #fff8e1; border: 1px solid #ffe082; padding: 0.75rem; border-radius: 6px; }
  /* Tablas extraidas de una pagina (dentro de la celda "Texto extraido"):
     scroll horizontal propio para que una tabla ancha no rompa el layout
     de la tabla de revision que la contiene. */
  td:has(table.tabla-extraida) { overflow-x: auto; display: block; max-width: 90vw; }
  table.tabla-extraida { width: auto; margin: 0.5rem 0; }
  table.tabla-extraida th, table.tabla-extraida td {
    border: 1px solid #999; padding: 0.35rem 0.6rem; font-size: 0.8rem;
    max-width: 420px; white-space: normal; word-break: break-word;
  }
  table.tabla-extraida th { background: #eef2ff; }
</style>
</head>
<body>
  <h1>📋 Revisión de baja confiabilidad — ${escapeHtml(norma.document_key)}</h1>
  <p>${escapeHtml(norma.titulo ?? "")}</p>
  <div class="nota">
    Corrige el texto en la plantilla .txt que te envié junto a este reporte,
    comparando con el PDF adjunto, y reenvía ese mismo archivo .txt a este
    chat cuando termines. No necesitas entrar a Supabase.
  </div>
  <table>
    <thead><tr><th>Página</th><th>Calidad</th><th>Motivo</th><th>Texto extraído (muestra)</th></tr></thead>
    <tbody>${filas}</tbody>
  </table>
</body>
</html>`;
}

function construirPlantillaTxtRevision(
  documentKey: string,
  paginas: any[],
  tipoRevision: ManualReviewKind,
  motivoRevision?: RevisionReason,
  revisionId?: string,
): string {
  const encabezado = [
    revisionId ? `# REVISION_ID: ${revisionId}` : null,
    `# NORMA: ${documentKey}`,
    `# TIPO_REVISION: ${tipoRevision}`,
    motivoRevision ? `# MOTIVO_REVISION: ${motivoRevision}` : null,
    "# Instrucciones: corrige el texto de cada pagina comparando con el PDF adjunto.",
    "# No modifiques ni borres las lineas que empiezan con \"### PAGINA\".",
    "# Las tablas se muestran como \"Etiqueta: valor\" por fila (no como columnas con |).",
    "# Edita solo lo que va despues de los \":\" -- no cambies las etiquetas ni las lineas \"=====\".",
    "# Cuando termines, reenvia este mismo archivo (como documento, no como texto) a este chat.",
    "",
  ].filter(Boolean).join("\n");

  const bloques = paginas.map((p) => {
    const motivo = [
      `calidad actual: ${p.quality_score}`,
      `metodo: ${p.extraction_method ?? "?"}`,
      p.source_asset_id != null ? `source_asset_id: ${p.source_asset_id}` : null,
      p.ocr_confidence != null ? `confianza ocr: ${p.ocr_confidence}` : null,
      p.posible_formula ? "posible formula/notacion tecnica" : null,
    ].filter(Boolean).join(", ");

    const texto = convertirTablasATextoEditable(p.text_normalized ?? p.text_raw ?? "");
    return `### PAGINA ${p.page_number} (${motivo})\n${texto}\n`;
  });

  return `${encabezado}\n${bloques.join("\n")}`;
}

/** Envia el PDF original de una norma sin romper el flujo si falla:
 * 1) por URL (Telegram lo descarga), 2) descargandolo aqui y subiendolo,
 * 3) si ninguno sirve, manda el enlace como texto. */
async function enviarPdfNorma(chatId: string, pdfUrl: string, caption: string): Promise<void> {
  try {
    await telegram("sendDocument", { chat_id: chatId, document: pdfUrl, caption });
    return;
  } catch (error) {
    console.warn("PDF_POR_URL_FALLO:", String(error));
  }
  try {
    const resp = await fetch(pdfUrl);
    if (resp.ok) {
      const bytes = new Uint8Array(await resp.arrayBuffer());
      if (bytes.length > 0 && bytes.length < 45 * 1024 * 1024) {
        const formData = new FormData();
        formData.append("chat_id", chatId);
        formData.append("caption", caption);
        formData.append("document", new Blob([bytes], { type: "application/pdf" }), "norma.pdf");
        const r = await fetch(`${TELEGRAM_API}/sendDocument`, { method: "POST", body: formData });
        if (r.ok) return;
      }
    }
  } catch (error) {
    console.warn("PDF_DESCARGA_FALLO:", String(error));
  }
  await sendMessage(
    chatId,
    `${caption}\nNo pude adjuntar el PDF; ábrelo aquí: ${escapeHtml(pdfUrl)}`,
  );
}

/** Genera y envia el reporte HTML, el PDF y la plantilla .txt de una norma
 * con paginas de baja confiabilidad. Usada tanto por /normarevisar como por
 * el boton correspondiente en /normasrevisar. */
async function enviarRevisionNorma(chatId: string, documentKey: string) {
  try {
    const resultado = await getPaginasBajaCalidad(documentKey);

    if (!resultado) {
      return await sendMessage(chatId, `No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`);
    }

    const { norma, paginas } = resultado;

    if (!paginas.length) {
      return await sendMessage(chatId, `✅ "${escapeHtml(documentKey)}" no tiene páginas pendientes de revisión.`);
    }

    const html = construirReporteHtmlRevision(norma, paginas);
    await enviarDocumentoTexto(
      chatId,
      html,
      `revision_${documentKey}.html`,
      "text/html",
      `📋 Reporte de revisión — ${documentKey} (${paginas.length} página(s))`,
    );

    if (norma.pdf_url) {
      await enviarPdfNorma(chatId, norma.pdf_url, `📄 PDF original — ${documentKey}`);
    }

    const plantilla = construirPlantillaTxtRevision(documentKey, paginas, "contenido");
    await enviarDocumentoTexto(
      chatId,
      plantilla,
      `plantilla_${documentKey}.txt`,
      "text/plain",
      "✏️ Corrige el texto de cada página comparando con el PDF y reenvía este mismo archivo (como documento) a este chat cuando termines.",
    );

    return new Response("OK", { status: 200 });
  } catch (error) {
    console.error("NORMAREVISAR_ERROR:", error);
    return await sendMessage(chatId, `⚠️ Error al generar la revisión: ${escapeHtml(String(error))}`);
  }
}

/** Igual que enviarRevisionNorma pero para paginas con tablas sin verificar
 * (texto legible, pero nadie confirmo que la tabla quedo bien reconstruida
 * columna por columna). Reutiliza el mismo reporte HTML y la misma
 * plantilla .txt: el admin compara la tabla en Markdown contra el PDF y, si
 * esta bien, reenvia el archivo sin cambios; si esta mal, corrige el bloque
 * de la tabla a mano antes de reenviarlo. */
async function enviarRevisionTablas(chatId: string, documentKey: string) {
  try {
    const resultado = await getPaginasConTablas(documentKey);

    if (!resultado) {
      return await sendMessage(chatId, `No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`);
    }

    const { norma, paginas } = resultado;

    if (!paginas.length) {
      return await sendMessage(chatId, `✅ "${escapeHtml(documentKey)}" no tiene tablas pendientes de verificación.`);
    }

    const html = construirReporteHtmlRevision(norma, paginas);
    await enviarDocumentoTexto(
      chatId,
      html,
      `tablas_${documentKey}.html`,
      "text/html",
      `📋 Reporte de tablas — ${documentKey} (${paginas.length} página(s))`,
    );

    if (norma.pdf_url) {
      await enviarPdfNorma(chatId, norma.pdf_url, `📄 PDF original — ${documentKey}`);
    }

    const plantilla = construirPlantillaTxtRevision(documentKey, paginas, "tabla");
    await enviarDocumentoTexto(
      chatId,
      plantilla,
      `tablas_${documentKey}.txt`,
      "text/plain",
      "✏️ Compara el bloque \"Tabla:\" de cada página contra el PDF. Si la tabla está bien asignada (exportador/importador, montos, plazos, etc.), reenvía este mismo archivo sin cambios; si está mal, corrígela y reenvíalo.",
    );

    return new Response("OK", { status: 200 });
  } catch (error) {
    console.error("TABLAREVISAR_ERROR:", error);
    return await sendMessage(chatId, `⚠️ Error al generar la revisión de tablas: ${escapeHtml(String(error))}`);
  }
}

/** Igual que enviarRevisionNorma/enviarRevisionTablas pero manda TODAS las
 * paginas de la norma, sin filtrar por calidad ni tablas: para revisar a
 * demanda un documento puntual (ej. recien detectado) aunque el sistema no
 * haya marcado ninguna pagina como sospechosa. Reusa exactamente el mismo
 * reporte HTML, PDF y plantilla .txt -y la misma aplicarRevisionManualNorma
 * al recibir la correccion- que /normarevisar y /tablarevisar. */
async function enviarRevisionCompleta(chatId: string, documentKey: string) {
  try {
    const resultado = await getTodasLasPaginas(documentKey);

    if (!resultado) {
      return await sendMessage(chatId, `No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`);
    }

    const { norma, paginas } = resultado;

    if (!paginas.length) {
      return await sendMessage(
        chatId,
        `"${escapeHtml(documentKey)}" todavía no tiene texto extraído -corre primero extract_normativa_text_simple.py para esta norma-.`,
      );
    }

    const html = construirReporteHtmlRevision(norma, paginas);
    await enviarDocumentoTexto(
      chatId,
      html,
      `revision_completa_${documentKey}.html`,
      "text/html",
      `📋 Reporte completo — ${documentKey} (${paginas.length} página(s))`,
    );

    if (norma.pdf_url) {
      await enviarPdfNorma(chatId, norma.pdf_url, `📄 PDF original — ${documentKey}`);
    }

    const plantilla = construirPlantillaTxtRevision(documentKey, paginas, "contenido_completo");
    await enviarDocumentoTexto(
      chatId,
      plantilla,
      `revision_completa_${documentKey}.txt`,
      "text/plain",
      "✏️ Corrige el texto de cada página comparando con el PDF (todas las páginas, no solo las marcadas como dudosas) y reenvía este mismo archivo a este chat cuando termines.",
    );

    return new Response("OK", { status: 200 });
  } catch (error) {
    console.error("REVISARNORMA_ERROR:", error);
    return await sendMessage(chatId, `⚠️ Error al generar la revisión: ${escapeHtml(String(error))}`);
  }
}

/** Parsea la plantilla .txt devuelta por un admin, valida su estructura,
 * aplica la correccion y vuelve a evaluar las paginas revisadas. */
async function aplicarRevisionManualNorma(
  contenido: string,
  reviewerChatId: string,
): Promise<{
  ok: boolean;
  mensaje: string;
  documentKey?: string;
  paginasActualizadas?: number;
  paginasRevisadas?: number[];
  pendientes?: string[];
  normaId?: string;
  nextRevision?: { reason: RevisionReason; pageNumber: number };
}> {
  const matchNorma = contenido.match(/^#\s*NORMA:\s*(.+)$/m);
  if (!matchNorma) {
    return { ok: false, mensaje: "No encontré la línea \"# NORMA: ...\". Usa la plantilla original sin borrar sus encabezados." };
  }

  const documentKey = matchNorma[1].trim();
  const tipoRevision = parseManualReviewKind(contenido);
  const motivoRevision = parseManualReviewReason(contenido);
  const revisionId = parseRevisionId(contenido);

  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) {
    return { ok: false, mensaje: `No encontré ninguna norma con document_key "${documentKey}".` };
  }

  const partes = contenido.split(/^### PAGINA /m).slice(1);
  if (!partes.length) {
    return { ok: false, mensaje: "No encontré ningún bloque \"### PAGINA N (...)\" en el archivo." };
  }

  let actualizadas = 0;
  const revisadas: number[] = [];
  const paginaIds: string[] = [];
  const observaciones: string[] = [];

  for (const parte of partes) {
    const match = parte.match(/^(\d+)\s*\(([^)]*)\)\s*\n([\s\S]*)$/);
    if (!match) continue;

    const pageNumber = parseInt(match[1], 10);
    if (revisionId && motivoRevision) {
      const expectedRevisionId = buildRevisionId(documentKey, pageNumber, motivoRevision);
      if (revisionId !== expectedRevisionId) {
        observaciones.push(`pág. ${pageNumber}: REVISION_ID no coincide con norma/página/tipo esperado`);
        continue;
      }
    }
    const descriptor = match[2];
    const sourceAssetId = parseSourceAssetId(descriptor);
    const textoCorregido = reconstruirTablasDesdeTextoEditable(match[3].trim().normalize("NFC"));
    if (!textoCorregido) {
      observaciones.push(`pág. ${pageNumber}: texto vacío`);
      continue;
    }

    let pageQuery = supabase
      .from("digemid_norma_paginas")
      .select("id, source_asset_id, text_raw, text_normalized")
      .eq("norma_id", norma.id)
      .eq("page_number", pageNumber);

    if (sourceAssetId != null) pageQuery = pageQuery.eq("source_asset_id", sourceAssetId);

    const { data: candidatas, error: pageError } = await pageQuery;
    if (pageError || !candidatas || candidatas.length !== 1) {
      observaciones.push(`pág. ${pageNumber}: no pude identificar una única página fuente`);
      continue;
    }

    const pagina = candidatas[0];
    const textoAnterior = pagina.text_normalized ?? pagina.text_raw ?? "";
    const issues = validateReviewedText(motivoRevision, textoAnterior, textoCorregido);
    if (issues.length) {
      observaciones.push(`pág. ${pageNumber}: ${issues.join("; ")}`);
      continue;
    }

    const { error: applyError } = await supabase.rpc("apply_digemid_norma_revision", {
      p_pagina_id: pagina.id,
      p_texto_revisado: textoCorregido,
      p_tipo_revision: tipoRevision,
      p_revisor_id: reviewerChatId,
      p_metadata: {
        document_key: documentKey,
        template_source_asset_id: sourceAssetId,
        motivo_revision: motivoRevision,
        revision_id: revisionId,
      },
    });

    if (applyError) {
      observaciones.push(`pág. ${pageNumber}: error al guardar la revisión`);
      continue;
    }

    actualizadas += 1;
    revisadas.push(pageNumber);
    paginaIds.push(pagina.id);
  }

  if (!actualizadas) {
    return {
      ok: false,
      mensaje: observaciones.length
        ? `La revisión sigue observada: ${observaciones.join(" | ")}`
        : "No se pudo aplicar ninguna página revisada.",
      documentKey,
      paginasActualizadas: 0,
      paginasRevisadas: revisadas,
    };
  }

  const pendientes: string[] = [];
  if (paginaIds.length) {
    const { data: estados } = await supabase
      .from("digemid_norma_paginas")
      .select("page_number, quality_score, revisado_manual, has_tables, tabla_verificada, posible_formula, posible_grafico, es_formulario_anexo")
      .in("id", paginaIds);

    for (const p of estados ?? []) {
      const razones = revisionReasons(p as RevisionPage, UMBRAL_BAJA_CALIDAD_NORMA);
      if (razones.length) {
        pendientes.push(
          `pág. ${p.page_number}: ${razones.map((r) => REVISION_LABELS[r]).join(", ")}`,
        );
      }
    }
  }

  pendientes.push(...observaciones);

  let nextRevision: { reason: RevisionReason; pageNumber: number } | undefined;
  const { data: paginasNorma } = await supabase
    .from("digemid_norma_paginas")
    .select("page_number, quality_score, revisado_manual, has_tables, tabla_verificada, posible_formula, posible_grafico, es_formulario_anexo")
    .eq("norma_id", norma.id)
    .order("page_number");

  for (const p of (paginasNorma ?? []) as RevisionPage[]) {
    const reasons = revisionReasons(p, UMBRAL_BAJA_CALIDAD_NORMA);
    if (reasons.length) {
      nextRevision = { reason: reasons[0], pageNumber: Number(p.page_number) };
      break;
    }
  }

  return {
    ok: true,
    mensaje: "ok",
    documentKey,
    paginasActualizadas: actualizadas,
    paginasRevisadas: revisadas,
    pendientes,
    normaId: norma.id,
    nextRevision,
  };
}

const NORMATIVA_STORAGE_BUCKET = "digemid-documentos";

const NORMAPDF_PENDIENTE_MINUTOS = 30;

/** Envia las instrucciones para subir a mano el PDF de UNA norma puntual.
 * Ademas de la opcion de caption ("/normapdf DOCUMENT_KEY" adjunto al PDF),
 * deja registrado en digemid_normapdf_pendientes que este chat espera el PDF
 * de esta norma durante NORMAPDF_PENDIENTE_MINUTOS: asi, en Telegram movil
 * (donde adjuntar archivo y escribir caption a la vez es incomodo), basta con
 * mandar el PDF solo, sin nada mas, y se ata a la norma correcta igual. */
async function enviarInstruccionNormaPdf(chatId: string, documentKey: string): Promise<Response> {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("document_key, titulo, pdf_url, process_status")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) {
    return await sendMessage(chatId, `No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`);
  }

  const expiraEn = new Date(Date.now() + NORMAPDF_PENDIENTE_MINUTOS * 60 * 1000).toISOString();
  await supabase
    .from("digemid_normapdf_pendientes")
    .upsert({ chat_id: chatId, document_key: documentKey, expira_en: expiraEn }, { onConflict: "chat_id" });

  return await sendMessage(
    chatId,
    `📄 Listo. Ahora mándame el PDF de <b>${escapeHtml(documentKey)}</b>` +
      `${norma.titulo ? ` (${escapeHtml(norma.titulo)})` : ""} como documento adjunto — ` +
      "no necesitas escribir nada más, ni como pie de foto ni aparte.\n\n" +
      `Tienes ${NORMAPDF_PENDIENTE_MINUTOS} minutos. Si prefieres, también puedes seguir usando el pie de foto ` +
      `<code>/normapdf ${escapeHtml(documentKey)}</code> al adjuntar el archivo, como antes.`,
  );
}

const POES_STORAGE_BUCKET = "poes-usuarios";
const POES_PENDIENTE_MINUTOS = 30;
/**
 * Diagnostico del disparo inmediato, sin efectos: comprueba que el secreto exista
 * y que GitHub lo acepte leyendo el workflow (GET), sin lanzar ninguna corrida.
 * Nunca devuelve ni registra el valor del token.
 */
async function diagnosticarDispatchPoes(): Promise<string> {
  const token = Deno.env.get("GH_DISPATCH_TOKEN");
  const repo = Deno.env.get("GH_DISPATCH_REPO") ?? "edwinvqm38-commits/regalert-digemid";
  if (!token) {
    return "❌ <b>Disparo inmediato desactivado.</b> No existe el secreto <code>GH_DISPATCH_TOKEN</code> en las " +
      "Edge Functions de Supabase. Sin él, el análisis espera al cron de GitHub (puede tardar horas).";
  }
  try {
    const respuesta = await fetch(
      `https://api.github.com/repos/${repo}/actions/workflows/digemid-poes-analizar-pendientes.yml`,
      {
        headers: {
          "Authorization": `Bearer ${token}`,
          "Accept": "application/vnd.github+json",
          "X-GitHub-Api-Version": "2022-11-28",
        },
        signal: AbortSignal.timeout(8000),
      },
    );
    if (respuesta.ok) {
      return `✅ <b>Disparo inmediato listo.</b> El token existe y GitHub lo acepta para <code>${escapeHtml(repo)}</code>. ` +
        "Si algún análisis tarda, revisa que el token tenga permiso «Actions: Read and write».";
    }
    if (respuesta.status === 401) {
      return "❌ El token existe pero GitHub lo rechaza (401): está vencido o mal copiado. Crea uno nuevo.";
    }
    if (respuesta.status === 403 || respuesta.status === 404) {
      return `❌ El token existe pero no puede usar este repo (${respuesta.status}). Debe ser un token fine-grained ` +
        `con acceso a <code>${escapeHtml(repo)}</code> y permiso «Actions: Read and write».`;
    }
    return `⚠️ GitHub respondió ${respuesta.status}. Intenta de nuevo en unos minutos.`;
  } catch (error) {
    return `⚠️ No pude contactar a GitHub: ${escapeHtml(String(error))}`;
  }
}

/** true si este chat todavia puede subir un POES hoy (ultimas 24 h). */
async function poesCupoDisponible(chatId: string): Promise<boolean> {
  if (isAdmin(chatId)) return true;
  const desde = new Date(Date.now() - 24 * 60 * 60 * 1000).toISOString();
  const { count, error } = await supabase
    .from("digemid_poes")
    .select("id", { count: "exact", head: true })
    .eq("chat_id", chatId)
    .gte("created_at", desde);
  if (error) {
    console.error("POES_CUPO_ERROR:", error);
    return false;
  }
  return (count ?? 0) < POES_MAX_POR_DIA;
}

const POES_MENSAJE_SIN_CUPO =
  `⚠️ Llegaste al máximo de ${POES_MAX_POR_DIA} POES por día. Vuelve a intentarlo mañana.`;

/** Deja registrado en digemid_poes_pendientes que este chat espera un PDF de
 * POES (mismo patron que digemid_normapdf_pendientes/enviarInstruccionNormaPdf),
 * y pide el archivo. A diferencia de /normapdf, esto NO esta restringido a
 * administradores: cualquier usuario puede registrar su propio POES. */
async function enviarInstruccionPoes(chatId: string): Promise<Response> {
  if (!(await poesCupoDisponible(chatId))) {
    return await sendMessage(chatId, POES_MENSAJE_SIN_CUPO);
  }
  const expiraEn = new Date(Date.now() + POES_PENDIENTE_MINUTOS * 60 * 1000).toISOString();
  await supabase
    .from("digemid_poes_pendientes")
    .upsert({ chat_id: chatId, expira_en: expiraEn }, { onConflict: "chat_id" });

  return await sendMessage(
    chatId,
    "📄 Mándame tu POES (manual de procedimientos) en PDF como documento adjunto.\n\n" +
      `Tienes ${POES_PENDIENTE_MINUTOS} minutos. Primero corro un análisis automático (gratis, sin IA): ` +
      "completitud de páginas, índice contra el cuerpo, vigencia y normas citadas. Si quieres, después " +
      "puedes confirmar una revisión más profunda con IA (te muestro el precio antes de cobrar nada).",
  );
}

/** Si este chat ya subio ese mismo PDF, le muestra en que quedo en vez de analizarlo
 * y cobrarlo de nuevo. null: no es repetido y sigue el camino normal. */
async function avisarPoesRepetido(chatId: string, huella: string): Promise<Response | null> {
  const { data, error } = await supabase
    .from("digemid_poes")
    .select(COLUMNAS_REPETIDO)
    .eq("chat_id", chatId)
    .eq("huella_archivo", huella)
    .order("created_at", { ascending: false });
  if (error) {
    // Sin poder comprobarlo se analiza igual: el analisis inicial es gratis.
    console.error("POES_REPETIDO_ERROR:", error.message);
    return null;
  }
  const previo = elegirRepetido(data ?? []);
  if (!previo) return null;

  const nombre = escapeHtml(previo.file_name);
  const verEnWeb = webDisponible(chatId) ? [[{ text: "🌐 Ver en la web", callback_data: `web:${previo.id}` }]] : [];
  if (previo.estado === "pendiente_analisis") {
    return await sendMessage(chatId, `⏳ Ya recibí este mismo PDF (<b>${nombre}</b>) y lo estoy analizando. Te aviso apenas termine.`);
  }
  if (previo.estado === "confirmado_ia") {
    return await sendMessage(
      chatId,
      `⏳ Este mismo PDF (<b>${nombre}</b>) ya está en revisión con IA. No tienes que pagar otra vez.`,
      { inline_keyboard: verEnWeb },
    );
  }
  if (previo.estado === "cotizado") {
    return await sendMessage(
      chatId,
      `📄 Este mismo PDF (<b>${nombre}</b>) ya está analizado, así que no lo repetí. Falta decidir la revisión con IA.`,
      {
        inline_keyboard: [
          [
            { text: "✅ Pagar y revisar con IA", callback_data: `poes:confirmar:${previo.id}` },
            { text: "❌ Cancelar", callback_data: `poes:cancelar:${previo.id}` },
          ],
          ...verEnWeb,
        ],
      },
    );
  }

  const { data: revision } = await supabase.from("digemid_poes").select("reporte_ia, avance").eq("id", previo.id).maybeSingle();
  const { total, levantadas, pendientes } = resumenAvance(revision?.reporte_ia, revision?.avance);
  return await sendMessage(
    chatId,
    `📄 Es el mismo PDF que ya revisé (<b>${nombre}</b>). No lo analicé ni te cobré otra vez.\n\n` +
      (pendientes
        ? `Llevas <b>${levantadas} de ${total}</b> observaciones levantadas; faltan <b>${pendientes}</b>.\n\n` +
          "Cuando corrijas el manual, sube el PDF corregido y te muestro qué se resolvió."
        : total
        ? "Ya levantaste todas sus observaciones. Cuando tengas el PDF corregido, súbelo para comprobarlo."
        : "Esa revisión no dejó observaciones."),
    { inline_keyboard: verEnWeb },
  );
}

/** Sube el PDF de un POES de usuario a Storage y deja la fila en digemid_poes
 * en estado 'pendiente_analisis', lista para que scripts/poes_analizar_pendientes.py
 * (corre cada 15 min) la analice. No se analiza aqui mismo: evita que el
 * webhook (con timeout corto) tenga que correr OCR/extraccion de PDF. */
async function registrarPoesSubido(
  chatId: string,
  fileId: string,
  fileName: string,
): Promise<Response> {
  let bytes: Uint8Array;
  try {
    bytes = await descargarArchivoTelegram(fileId);
  } catch (error) {
    console.error("POES_DOWNLOAD_ERROR:", error);
    return await sendMessage(
      chatId,
      "⚠️ No pude descargar tu archivo desde Telegram. Intenta de nuevo con /poes.",
    );
  }
  if (bytes.byteLength > POES_MAX_BYTES) {
    return await sendMessage(
      chatId,
      `⚠️ Ese PDF pesa más de ${POES_MAX_BYTES / (1024 * 1024)} MB. Mándame uno más liviano.`,
    );
  }
  // Antes que el tope diario: mostrar lo que ya existe no gasta nada.
  const huella = await huellaArchivo(bytes);
  const repetido = await avisarPoesRepetido(chatId, huella);
  if (repetido) return repetido;
  if (!(await poesCupoDisponible(chatId))) {
    return await sendMessage(chatId, POES_MENSAJE_SIN_CUPO);
  }
  // La clave de Storage NO usa el nombre que manda el usuario (tildes, espacios
  // o "/" la harian invalida); el nombre original queda solo en file_name.
  const storagePath = `${chatId}/${Date.now()}_${crypto.randomUUID()}.pdf`;

  const { error: uploadError } = await supabase.storage
    .from(POES_STORAGE_BUCKET)
    .upload(storagePath, bytes, { contentType: "application/pdf" });

  if (uploadError) {
    console.error("POES_UPLOAD_ERROR:", uploadError);
    return await sendMessage(
      chatId,
      "⚠️ No pude guardar tu POES. Intenta de nuevo con /poes en unos minutos.",
    );
  }

  const { error: insertError } = await supabase.from("digemid_poes").insert({
    chat_id: chatId,
    file_name: fileName || "poes.pdf",
    storage_path: storagePath,
    huella_archivo: huella,
    estado: "pendiente_analisis",
  });

  if (insertError) {
    console.error("POES_INSERT_ERROR:", insertError);
    return await sendMessage(
      chatId,
      "⚠️ No pude registrar tu POES. Intenta de nuevo con /poes en unos minutos.",
    );
  }

  const disparado = await dispararWorkflowPoes("digemid-poes-analizar-pendientes.yml");

  return await sendMessage(
    chatId,
    disparado
      ? "✅ Recibí tu POES. Lo estoy analizando — te aviso por aquí mismo en unos minutos con el resultado."
      : "✅ Recibí tu POES. El análisis quedó en cola y puede tardar más de lo normal; te aviso por aquí mismo " +
        "apenas termine.",
  );
}

/**
 * Validacion de la matriz de requisitos para POES (solo administradores).
 * Los requisitos nacen como 'borrador' con cita literal verificada; una persona
 * los valida o descarta uno por uno. Solo los validados se usan para revisar POES.
 */
// Ultima posicion mostrada por chat: si el requisito de referencia ya se valido o descarto,
// se continua desde ahi en vez de volver al principio.
const memoriaRequisitos = new Map<string, number>();
function ultimoIndiceResuelto(chatId: string): number {
  return memoriaRequisitos.get(chatId) ?? 0;
}

async function mostrarRequisitoPendiente(chatId: string, despuesDeId?: string, continuar = false): Promise<Response> {
  const { count } = await supabase
    .from("digemid_poes_requisitos")
    .select("id", { count: "exact", head: true })
    .eq("estado", "borrador");

  if (!count) {
    const { count: validados } = await supabase
      .from("digemid_poes_requisitos")
      .select("id", { count: "exact", head: true })
      .eq("estado", "validado");
    return await sendMessage(
      chatId,
      `✅ No hay requisitos por validar. Requisitos validados: <b>${Number(validados ?? 0)}</b>.`,
    );
  }

  // Orden de trabajo: por norma, luego por tema y pagina, para validar lo parecido seguido.
  const { data: todos } = await supabase
    .from("digemid_poes_requisitos")
    .select("id, tema, requisito, norma_ref, articulo, pagina_norma, cita, validado_por")
    .eq("estado", "borrador")
    .order("norma_ref", { ascending: true })
    .order("tema", { ascending: true })
    .order("pagina_norma", { ascending: true })
    .order("id", { ascending: true })
    .limit(1000);
  const lista: any[] = todos ?? [];
  if (!lista.length) return await sendMessage(chatId, "✅ No hay requisitos por validar.");

  // "Saltar" avanza al siguiente en este orden (da la vuelta al final); sin referencia, el primero.
  // Si el requisito de referencia ya se resolvio (ya no es borrador), el siguiente ocupa su lugar.
  let indice = 0;
  if (despuesDeId) {
    const posicion = lista.findIndex((x) => x.id === despuesDeId);
    indice = posicion >= 0 ? (posicion + 1) % lista.length : Math.min(ultimoIndiceResuelto(chatId), lista.length - 1);
  } else if (continuar) {
    // Se acaba de validar/descartar uno: el siguiente ya ocupa esa posicion.
    indice = Math.min(ultimoIndiceResuelto(chatId), lista.length - 1);
  }
  const r: any = lista[indice];
  memoriaRequisitos.set(chatId, indice);
  const mismoGrupo = lista.filter((x) => x.norma_ref === r.norma_ref && x.tema === r.tema);
  const posicionEnGrupo = mismoGrupo.findIndex((x) => x.id === r.id) + 1;

  const texto = [
    `📋 <b>Requisito por validar</b> (${Number(count)} pendientes)`,
    `<b>${escapeHtml(r.norma_ref)}</b> · tema ${posicionEnGrupo} de ${mismoGrupo.length} en este grupo`,
    "",
    `<b>Tema:</b> ${escapeHtml(r.tema)}`,
    `<b>Requisito:</b> ${escapeHtml(r.requisito)}`,
    "",
    `<b>Norma:</b> <code>${escapeHtml(r.norma_ref)}</code>${r.articulo ? " · " + escapeHtml(r.articulo) : ""} · pág. ${Number(r.pagina_norma)}`,
    `<b>Cita textual:</b> «${escapeHtml(r.cita)}»`,
    etiquetaPropuesta(r.validado_por) ? `\n${etiquetaPropuesta(r.validado_por)}` : "",
    "",
    "Valida solo si el requisito refleja lo que dice la norma y aplica a una botica/farmacia.",
  ].join("\n");

  return await sendMessage(chatId, texto, {
    inline_keyboard: [[
      { text: "✅ Validar", callback_data: `req:validar:${r.id}` },
      { text: "❌ Descartar", callback_data: `req:descartar:${r.id}` },
      { text: "⏭ Saltar", callback_data: `req:saltar:${r.id}` },
    ]],
  });
}

async function resolverRequisito(chatId: string, requisitoId: string, accion: "validar" | "descartar" | "saltar"): Promise<Response> {
  if (accion === "validar") {
    const { data: fila } = await supabase.from("digemid_poes_requisitos").select("norma_ref").eq("id", requisitoId).maybeSingle();
    const bloqueo = fila?.norma_ref ? await bloqueoDependencias(fila.norma_ref) : null;
    if (bloqueo) return await sendMessage(chatId, bloqueo);
  }
  if (accion !== "saltar") {
    const { data: filas, error } = await supabase
      .from("digemid_poes_requisitos")
      .update({
        estado: accion === "validar" ? "validado" : "descartado",
        validado_por: chatId,
        validado_en: new Date().toISOString(),
      })
      .eq("id", requisitoId)
      .eq("estado", "borrador")
      .select("id");

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al guardar: ${escapeHtml(error.message)}`);
    }
    if (!filas || !filas.length) {
      await sendMessage(chatId, "ℹ️ Ese requisito ya estaba resuelto. Sigo con el siguiente.");
    }
  }
  return await mostrarRequisitoPendiente(chatId, accion === "saltar" ? requisitoId : undefined, accion !== "saltar");
}


/** Devuelve el mensaje de bloqueo si la norma aun tiene modificaciones sin confirmar o modificatorias sin texto; si no, null. */
async function bloqueoDependencias(normaRef: string): Promise<string | null> {
  const { data: norma } = await supabase.from("digemid_normas").select("id").eq("document_key", normaRef).maybeSingle();
  if (!norma?.id) return null;
  const { data: rels } = await supabase
    .from("digemid_norma_relaciones")
    .select("norma_origen_id, norma_origen_document_key, estado")
    .eq("norma_afectada_id", norma.id);
  const lista: any[] = rels ?? [];
  if (!lista.length) return null;

  const ids = [...new Set(lista.map((r) => r.norma_origen_id).filter(Boolean))];
  const conTexto = new Set<string>();
  if (ids.length) {
    const { data: pags } = await supabase.from("digemid_norma_paginas").select("norma_id").in("norma_id", ids).limit(10000);
    for (const p of pags ?? []) conTexto.add((p as any).norma_id);
  }
  const ev = evaluarDependencias(lista.map((r) => ({
    origen: r.norma_origen_document_key ?? "norma sin clave",
    estado: r.estado,
    paginasOrigen: r.norma_origen_id && conTexto.has(r.norma_origen_id) ? 1 : 0,
  })));
  return ev.bloqueada ? mensajeBloqueoDependencias(normaRef, ev) : null;
}

/** Manda los borradores de una norma en archivos TXT para revisarlos con ChatGPT. */
async function exportarRequisitosChatgpt(chatId: string, argumento: string | undefined): Promise<Response> {
  const palabras = (argumento ?? "").split(/\s+/).filter(Boolean);
  const forzar = palabras.some((w) => w.toLowerCase() === "forzar");
  const clave = palabras.find((w) => w.toLowerCase() !== "forzar");
  const { data: filas, error } = await supabase
    .from("digemid_poes_requisitos")
    .select("id, tema, requisito, norma_ref, articulo, pagina_norma, cita, validado_por")
    .eq("estado", "borrador")
    .order("norma_ref", { ascending: true })
    .order("tema", { ascending: true })
    .order("pagina_norma", { ascending: true })
    .order("id", { ascending: true })
    .limit(2000);
  if (error) return await sendMessage(chatId, `⚠️ Error al leer requisitos: ${escapeHtml(error.message)}`);

  const borradores: any[] = filas ?? [];
  const porNorma = new Map<string, any[]>();
  for (const r of borradores) {
    if (!porNorma.has(r.norma_ref)) porNorma.set(r.norma_ref, []);
    porNorma.get(r.norma_ref)!.push(r);
  }

  if (!clave) {
    if (!porNorma.size) return await sendMessage(chatId, "✅ No hay requisitos pendientes de validar.");
    const lineas = [...porNorma.entries()].map(([k, v]) => `• <code>${escapeHtml(k)}</code>: ${v.length} pendientes`);
    return await sendMessage(
      chatId,
      "📤 <b>Exportar requisitos para ChatGPT</b>\n\n" + lineas.join("\n") +
        "\n\nEscribe <code>/requisitosexportar CLAVE</code> con la norma que quieras revisar. Ejemplo: " +
        "<code>/requisitosexportar DS-014-2011-SA</code>",
    );
  }

  const normaRef = [...porNorma.keys()].find((k) => k.toLowerCase() === clave.toLowerCase());
  if (!normaRef) {
    return await sendMessage(chatId, `No hay requisitos pendientes para "${escapeHtml(clave)}". Mira la lista con /requisitosexportar.`);
  }

  if (!forzar) {
    const bloqueo = await bloqueoDependencias(normaRef);
    if (bloqueo) {
      return await sendMessage(
        chatId,
        bloqueo + `\n\n<i>Si solo quieres preparar el paquete sin validar nada, usa</i> <code>/requisitosexportar ${escapeHtml(normaRef)} forzar</code>. ` +
          "Aun así no podrás importar ni validar hasta cerrar lo anterior.",
      );
    }
  }
  const pendientesNorma: any[] = porNorma.get(normaRef)!.filter((r) => !String(r.validado_por ?? "").startsWith("chatgpt:"));
  if (!pendientesNorma.length) {
    return await sendMessage(chatId, `Los pendientes de ${escapeHtml(normaRef)} ya fueron revisados por ChatGPT. Confírmalos con /requisitos.`);
  }

  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, tipo_norma, fecha_publicacion, estado_vigencia, entidad_emisora, pdf_url, file_storage_path")
    .eq("document_key", normaRef)
    .maybeSingle();

  const totalRequisitos = pendientesNorma.length;
  const nombresArchivos = [`requisitos_${normaRef}.txt`];
  await sendMessage(
    chatId,
    `📤 <b>Paquete para ChatGPT — ${escapeHtml(normaRef)}</b>\n` +
      `Te mando 1) el prompt, 2) el PDF de la norma y 3) <b>un solo TXT</b> con los ${totalRequisitos} requisitos, separados por títulos de tema.\n\n` +
      "<b>En ChatGPT:</b> pega el prompt y sube el TXT y el PDF. ChatGPT revisa y te entrega un archivo <b>_REVISADO</b>.\n" +
      "<b>Aquí:</b> reenvíame ese archivo como documento (.txt o .zip) y lo leo.\n\n" +
      "ChatGPT solo propone: tú das el visto bueno al final.",
  );

  // Contexto propio de esta norma: quien la modifica/deroga, a quien afecta y que temas cubre.
  let afectadaPor: { tipo: string; norma: string; fragmento?: string | null }[] = [];
  let afecta: { tipo: string; norma: string; fragmento?: string | null }[] = [];
  if (norma?.id) {
    const { data: relA } = await supabase
      .from("digemid_norma_relaciones")
      .select("norma_origen_document_key, tipo_relacion, fragmento_fuente")
      .eq("norma_afectada_id", norma.id)
      .eq("estado", "confirmada");
    afectadaPor = (relA ?? []).map((r: any) => ({
      tipo: r.tipo_relacion,
      norma: r.norma_origen_document_key ?? "otra norma",
      fragmento: r.fragmento_fuente,
    }));
    const { data: relB } = await supabase
      .from("digemid_norma_relaciones")
      .select("descripcion_afectada, tipo_relacion, fragmento_fuente")
      .eq("norma_origen_id", norma.id)
      .eq("estado", "confirmada");
    afecta = (relB ?? []).map((r: any) => ({
      tipo: r.tipo_relacion,
      norma: r.descripcion_afectada ?? "otra norma",
      fragmento: r.fragmento_fuente,
    }));
  }
  const conteoTemas = new Map<string, number>();
  for (const r of pendientesNorma) conteoTemas.set(r.tema, (conteoTemas.get(r.tema) ?? 0) + 1);
  const temas = [...conteoTemas.entries()].map(([tema, n]) => ({ tema, n })).sort((a, b) => b.n - a.n);

  const prompt = construirPromptNorma(
    {
      documentKey: normaRef,
      titulo: norma?.titulo ?? normaRef,
      tipo: norma?.tipo_norma,
      fechaPublicacion: norma?.fecha_publicacion,
      estadoVigencia: norma?.estado_vigencia,
      entidad: norma?.entidad_emisora,
      afectadaPor,
      afecta,
      temas,
      nombresArchivos,
    },
    totalRequisitos,
    1,
  );
  await enviarDocumentoTexto(chatId, prompt, `prompt_${normaRef}.txt`, "text/plain", "1️⃣ Prompt para pegar en ChatGPT");

  let pdfEnviado = false;
  try {
    let bytes: Uint8Array | null = null;
    if (norma?.file_storage_path) {
      const { data: blob } = await supabase.storage.from(NORMATIVA_STORAGE_BUCKET).download(norma.file_storage_path);
      if (blob) bytes = new Uint8Array(await blob.arrayBuffer());
    }
    if (!bytes && norma?.pdf_url) {
      const resp = await fetch(norma.pdf_url);
      if (resp.ok) bytes = new Uint8Array(await resp.arrayBuffer());
    }
    if (bytes && bytes.length > 100 && bytes.length < 45 * 1024 * 1024 && bytes[0] === 0x25 && bytes[1] === 0x50) {
      await enviarDocumentoBytes(chatId, bytes, `${normaRef}.pdf`, "application/pdf", `2️⃣ PDF oficial — ${normaRef}`);
      pdfEnviado = true;
    }
  } catch (error) {
    console.warn("REQ_EXPORT_PDF_FALLO:", String(error));
  }
  if (!pdfEnviado) {
    // El PDF puede estar solo en Drive (el bot no lo lee): se manda el enlace para bajarlo desde el celular.
    let enlaceDrive: string | null = null;
    if (norma?.id) {
      const { data: asset } = await supabase
        .from("digemid_norma_assets")
        .select("drive_file_id")
        .eq("norma_id", norma.id)
        .eq("asset_tipo", "pdf_original")
        .not("drive_file_id", "is", null)
        .order("id", { ascending: false })
        .limit(1)
        .maybeSingle();
      if (asset?.drive_file_id) enlaceDrive = `https://drive.google.com/file/d/${asset.drive_file_id}/view`;
    }
    await sendMessage(
      chatId,
      enlaceDrive
        ? `📎 El PDF de <b>${escapeHtml(normaRef)}</b> está en tu Drive. Ábrelo, descárgalo y súbelo a ChatGPT junto con el prompt:\n${enlaceDrive}`
        : `⚠️ No pude adjuntar el PDF de ${escapeHtml(normaRef)} (el enlace no responde o pesa más de 45 MB). ` +
          "Súbelo con <code>/normapdf " + escapeHtml(normaRef) + "</code> y vuelve a pedir el paquete.",
    );
  }

  await enviarDocumentoTexto(
    chatId,
    construirArchivoUnico(normaRef, pendientesNorma),
    nombresArchivos[0],
    "text/plain",
    `3️⃣ Un solo archivo: ${totalRequisitos} requisitos separados por tema`,
  );
  return new Response("OK", { status: 200 });
}

/** Aplica el TXT que devolvio ChatGPT: deja las propuestas marcadas; no valida nada solo. */
async function importarRevisionRequisitos(chatId: string, textos: string[]): Promise<Response> {
  const { revisiones, problemas } = parsearRevisionRequisitos(textos.join("\n"));
  const partesInfo = resumenPartes(textos);
  if (!revisiones.length) {
    return await sendMessage(
      chatId,
      "⚠️ No encontré veredictos en ese archivo." +
        (problemas.length ? "\n" + problemas.slice(0, 8).map((p) => `• ${escapeHtml(p)}`).join("\n") : "") +
        "\nVerifica que ChatGPT devolvió el mismo archivo con los encabezados «=== REQ … ===» intactos.",
    );
  }

  // No se aplican observaciones sobre normas con modificaciones sin cerrar.
  const { data: refs } = await supabase
    .from("digemid_poes_requisitos")
    .select("norma_ref")
    .in("id", revisiones.map((rv) => rv.id))
    .eq("estado", "borrador");
  const bloqueos: string[] = [];
  for (const ref of new Set((refs ?? []).map((f: any) => f.norma_ref))) {
    const b = await bloqueoDependencias(ref as string);
    if (b) bloqueos.push(b);
  }
  if (bloqueos.length) {
    return await sendMessage(
      chatId,
      bloqueos.join("\n\n———\n\n") +
        "\n\n📌 No apliqué la revisión de ChatGPT. Tu archivo no se pierde: cuando esté todo cerrado, reenvíalo.",
    );
  }

  const conteo = { OK: 0, CORREGIR: 0, DESCARTAR: 0 };
  const normas = new Set<string>();
  const detalle: string[] = [];
  let noEncontrados = 0;

  for (const rev of revisiones) {
    const cambios: Record<string, unknown> = { validado_por: marcaPropuesta(rev.veredicto) };
    if (rev.veredicto === "CORREGIR" && rev.requisitoCorregido) cambios.requisito = rev.requisitoCorregido;
    const { data: filas } = await supabase
      .from("digemid_poes_requisitos")
      .update(cambios)
      .eq("id", rev.id)
      .eq("estado", "borrador")
      .select("id, norma_ref");
    if (!filas || !filas.length) {
      noEncontrados++;
      continue;
    }
    conteo[rev.veredicto]++;
    normas.add(filas[0].norma_ref);
    if (rev.veredicto !== "OK" && rev.motivo && detalle.length < 6) {
      detalle.push(`• ${rev.veredicto === "DESCARTAR" ? "❌" : "✏️"} ${escapeHtml(rev.motivo.slice(0, 140))}`);
    }
  }

  const texto = [
    "📥 <b>Revisión de ChatGPT recibida</b>",
    `✅ OK: <b>${conteo.OK}</b> · ✏️ Corregidos: <b>${conteo.CORREGIR}</b> · ❌ Para descartar: <b>${conteo.DESCARTAR}</b>`,
    partesInfo.total
      ? `📦 Partes recibidas: ${partesInfo.presentes.join(", ")} de ${partesInfo.total}` +
        (partesInfo.faltan.length ? ` — <b>faltan: ${partesInfo.faltan.join(", ")}</b>` : " — completo")
      : "",
    noEncontrados ? `ℹ️ ${noEncontrados} ya estaban resueltos o no existen.` : "",
    problemas.length ? `⚠️ ${problemas.length} bloque(s) sin veredicto válido (quedan pendientes).` : "",
    detalle.length ? "\n<b>Algunos motivos:</b>\n" + detalle.join("\n") : "",
    "",
    "Nada quedó validado todavía: tú das el visto bueno. Revisa unos cuantos con /requisitos (verás la marca de ChatGPT) " +
      "y, si coinciden con tu criterio, confirma el lote con los botones.",
  ].filter((l) => l !== "").join("\n");

  const teclado: any[][] = [];
  for (const norma of normas) {
    if (norma.length > 40) continue;
    if (conteo.OK) teclado.push([{ text: `✅ Validar los OK de ${norma}`, callback_data: `reqlote:ok:${norma}` }]);
    if (conteo.DESCARTAR) teclado.push([{ text: `❌ Descartar los marcados de ${norma}`, callback_data: `reqlote:no:${norma}` }]);
  }
  teclado.push([{ text: "📋 Revisar uno por uno", callback_data: "req:saltar:x" }]);
  return await sendMessage(chatId, texto, { inline_keyboard: teclado });
}

/** Confirma en bloque lo que ChatGPT propuso para una norma (accion de la persona). */
async function confirmarLoteRequisitos(chatId: string, accion: "ok" | "no", norma: string): Promise<Response> {
  const marca = accion === "ok" ? "chatgpt:ok" : "chatgpt:descartar";
  const bloqueo = await bloqueoDependencias(norma);
  if (bloqueo) return await sendMessage(chatId, bloqueo);
  const { data: filas, error } = await supabase
    .from("digemid_poes_requisitos")
    .update({
      estado: accion === "ok" ? "validado" : "descartado",
      validado_por: chatId,
      validado_en: new Date().toISOString(),
    })
    .eq("estado", "borrador")
    .eq("norma_ref", norma)
    .eq("validado_por", marca)
    .select("id");
  if (error) return await sendMessage(chatId, `⚠️ Error al guardar: ${escapeHtml(error.message)}`);
  return await sendMessage(
    chatId,
    `${accion === "ok" ? "✅ Validados" : "❌ Descartados"}: <b>${filas?.length ?? 0}</b> requisitos de <b>${escapeHtml(norma)}</b>.\n` +
      "Los corregidos por ChatGPT siguen pendientes: revísalos con /requisitos.",
  );
}

/** Guarda el avance del checklist en el ultimo POES revisado de este chat. */
async function guardarAvancePoes(chatId: string, texto: string): Promise<Response> {
  const avance = parsearAvancePoes(texto);
  if (!avance) {
    return await sendMessage(
      chatId,
      "⚠️ No entendí ese avance. En tu informe toca «Copiar avance» y pega aquí el texto completo, " +
        "por ejemplo: <code>/poesavance L:A-01,A-02 C:A-03 N:E-01</code>",
    );
  }

  const { data: poes } = await supabase
    .from("digemid_poes")
    .select("id, avance")
    .eq("chat_id", chatId)
    .eq("estado", "revisado")
    .order("ultima_revision_ia_en", { ascending: false })
    .limit(1)
    .maybeSingle();

  if (!poes) {
    return await sendMessage(chatId, "⚠️ Aún no tienes un POES revisado. Sube uno con /poes.");
  }

  const { error } = await supabase
    .from("digemid_poes")
    // Lo marcado en la web se guarda aparte y no se pierde.
    .update({ avance: { ...poes.avance, ...avance }, avance_en: new Date().toISOString() })
    .eq("id", poes.id)
    .eq("chat_id", chatId);

  if (error) {
    console.error("POES_AVANCE_ERROR:", error);
    return await sendMessage(chatId, "⚠️ No pude guardar tu avance. Intenta de nuevo en unos minutos.");
  }

  return await sendMessage(
    chatId,
    `✅ Avance guardado: ${avance.lev.length} levantada(s), ${avance.conf.length} por confirmar, ` +
      `${avance.na.length} no aplica. En tu próxima revisión del mismo POES te muestro qué se resolvió.`,
  );
}

/** Resuelve el boton "Confirmar revision con IA"/"Cancelar" que se manda
 * junto al analisis mecanico+cotizacion. El filtro por chat_id (ademas del
 * id) es defensa en profundidad: estos botones solo los ve el chat del
 * dueño del POES, pero evita que un id adivinado toque la fila de otro
 * usuario. El filtro por estado='cotizado' evita una doble confirmacion si
 * el usuario toca el boton dos veces mientras el primer clic ya se proceso. */
async function resolverConfirmacionPoes(
  chatId: string,
  poesId: string,
  accion: "confirmar" | "cancelar",
): Promise<Response> {
  if (accion === "confirmar" && !isAdmin(chatId)) {
    return await solicitarPagoPoes(chatId, poesId);
  }

  const nuevoEstado = accion === "confirmar" ? "confirmado_ia" : "cancelado";
  const { data: filas, error } = await supabase
    .from("digemid_poes")
    .update({ estado: nuevoEstado, updated_at: new Date().toISOString() })
    .eq("id", poesId)
    .eq("chat_id", chatId)
    .eq("estado", "cotizado")
    .select("id");

  if (error || !filas?.length) {
    return await sendMessage(
      chatId,
      "⚠️ No pude procesar esa acción (puede que ya se haya resuelto antes). Escribe /poes para subir uno nuevo.",
    );
  }

  if (accion === "confirmar") {
    await dispararWorkflowPoes("digemid-poes-revisar-confirmados.yml");
  }

  return await sendMessage(
    chatId,
    accion === "confirmar"
      ? "✅ Confirmado. Estoy preparando la revisión con IA — te la mando en cuanto esté lista."
      : "❌ Cancelado. No se hará la revisión con IA de este POES. Puedes subir otro con /poes cuando quieras.",
  );
}

// Verbos usados tanto en el mensaje de notificacion/lista de pendientes
// (presente) como en la confirmacion (pasado, ver VERBOS_CONFIRMACION).
const VERBOS_RELACION: Record<string, string> = {
  deroga: "derogaría",
  deja_sin_efecto: "dejaría sin efecto",
  modifica: "modificaría",
  sustituye: "sustituiría el texto de",
  incorpora: "incorporaría contenido en",
  exonera: "exoneraría/exceptuaría de la aplicación de",
  suspende: "suspendería",
  prorroga: "prorrogaría un plazo de",
  pendiente_verificacion: "posiblemente afectaría (efecto jurídico NO determinado con certeza) a",
  // FASE 2 (taxonomia ampliada): estos 5 son deliberadamente descriptivos,
  // ninguno altera vigencia (ver ESTADO_VIGENCIA_POR_RELACION mas abajo).
  complementa: "complementaría",
  reglamenta: "reglamentaría",
  aclara: "aclararía",
  anula_acto_administrativo: "anularía (acto administrativo) a",
  anula_disposicion_normativa: "anularía (disposición normativa) a",
};

const VERBOS_CONFIRMACION: Record<string, string> = {
  deroga: "derogó",
  deja_sin_efecto: "dejó sin efecto",
  modifica: "modificó",
  sustituye: "sustituyó el texto de",
  incorpora: "incorporó contenido en",
  exonera: "exoneró/exceptuó de la aplicación de",
  suspende: "suspendió",
  prorroga: "prorrogó un plazo de",
  pendiente_verificacion: "posiblemente afectó (sin confirmar efecto jurídico) a",
  complementa: "complementó",
  reglamenta: "reglamentó",
  aclara: "aclaró",
  anula_acto_administrativo: "anuló (acto administrativo) a",
  anula_disposicion_normativa: "anuló (disposición normativa) a",
};

// FASE 3 (corrige el riesgo real detectado en produccion: repuntar
// LEY-32319-2025 --deroga(parcial, articulo 9)--> LEY-29698 hubiera marcado
// TODA la ley como "derogada" con el diccionario plano que existia antes,
// cuando el texto solo deroga un articulo puntual). "estado_vigencia" ya NO
// es una tabla fija tipo_relacion -> estado: depende tambien de si la
// afectacion es total o parcial.
//
// alcance/articulos_afectados son la señal de si el efecto es total o
// parcial -la misma señal que ya usa el detector (scripts/detectar_derogaciones_normativa.py)
// para decidir "alcance". Cuando el modelo no reporto alcance pero SI dio
// articulos_afectados, se trata igual como parcial (evidencia mas fuerte
// que la ausencia de alcance): nunca al reves.
//
// - deroga/deja_sin_efecto TOTAL (sin articulos, alcance!=parcial) -> "derogada".
// - deroga/deja_sin_efecto PARCIAL (alcance=parcial o hay articulos_afectados)
//   -> "derogada_parcialmente" (la norma sigue vigente en lo demas; NUNCA
//   "derogada" completa por un solo articulo).
// - modifica/sustituye/incorpora -> "modificada" siempre (total o parcial):
//   "modificar" ya es, por definicion, una afectacion a partes de la norma,
//   no hace falta distinguir alcance aqui.
// - suspende -> "suspendida" (sin cambios en esta fase; no estaba en el
//   alcance de la validacion pedida).
// - exonera/prorroga/pendiente_verificacion/complementa/reglamenta/aclara/
//   anula_* -> undefined: "Mencion de una norma no es lo mismo que
//   modificarla", y ninguno de estos altera vigencia sola (ver FASE 2).
function calcularEstadoVigencia(
  tipoRelacion: string,
  alcance: string | null | undefined,
  articulosAfectados: string | null | undefined,
): string | undefined {
  const esParcial = alcance === "parcial" || Boolean(articulosAfectados && articulosAfectados.trim());

  if (tipoRelacion === "deroga" || tipoRelacion === "deja_sin_efecto") {
    return esParcial ? "derogada_parcialmente" : "derogada";
  }
  if (tipoRelacion === "modifica" || tipoRelacion === "sustituye" || tipoRelacion === "incorpora") {
    return "modificada";
  }
  if (tipoRelacion === "suspende") {
    return "suspendida";
  }
  return undefined;
}

/** Genera un document_key para una norma que no existe en la base (solo se
 * conoce por mencion de otra norma que la deroga/modifica/etc). Si no hay
 * tipo+numero+anio completos (norma citada de forma ambigua) cae a un hash
 * corto del texto para no bloquear la confirmacion del admin. Los acentos se
 * quitan por transliteracion (NFD) antes del slug para no dejar keys como
 * "ART-CULO-9" a partir de "ARTÍCULO 9". */
function construirDocumentKeyStub(
  tipoNorma: string | null,
  numero: string | null,
  anio: number | null,
  descripcion: string,
): string {
  if (tipoNorma && numero && anio) {
    return `${tipoNorma.toUpperCase()}-${numero}-${anio}`;
  }
  const sinAcentos = descripcion.normalize("NFD").replace(/[\u0300-\u036f]/g, "");
  const slug = sinAcentos.replace(/[^A-Za-z0-9]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 40).toUpperCase();
  return `NORM-${slug || crypto.randomUUID().slice(0, 8).toUpperCase()}`;
}

// --- H-08 (docs/AUDITORIA_RELACIONES_NORMATIVAS.md): antes de crear un
// registro nuevo para la norma citada, hay que buscar si YA existe una con
// la misma identidad (tipo+numero+a\u00f1o) -de lo contrario cada confirmacion
// manual duplicaba normas reales bajo un "stub" con otro document_key (ej.
// "Ley 29459" volvia a crearse aunque LEY-29459 ya estuviera en la base).
// Misma tabla canonica y misma regla conservadora que
// scripts/identidad_normativa.py::resolver_identidad: ante mas de una
// candidata, JAMAS se elige "la primera" ni se crea un duplicado.
const TIPOS_NORMA_CANONICOS: Record<string, string> = {
  "rm": "RM",
  "resolucion ministerial": "RM",
  "ds": "DS",
  "decreto supremo": "DS",
  "rd": "RD",
  "resolucion directoral": "RD",
  "ley": "LEY",
  "du": "DU",
  "decreto de urgencia": "DU",
  "rs": "RS",
  "resolucion suprema": "RS",
  "rvm": "RVM",
  "resolucion viceministerial": "RVM",
  "rj": "RJ",
  "resolucion jefatural": "RJ",
  "dl": "DL",
  "decreto legislativo": "DL",
  "rge": "RGE",
  "resolucion de gerencia general": "RGE",
};

function normalizarTipoNormaCitado(valor: string | null): string | null {
  if (!valor) return null;
  const sinAcentos = valor.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
  const plano = sinAcentos.replace(/\./g, "").replace(/\s+/g, " ").trim();
  return TIPOS_NORMA_CANONICOS[plano] ?? null;
}

function normalizarNumeroCitado(valor: string | null): string | null {
  if (!valor) return null;
  const match = valor.match(/\d+/);
  return match ? String(parseInt(match[0], 10)) : null;
}

/** Busca, entre las normas YA existentes en digemid_normas, si alguna
 * corresponde a la identidad citada (tipo+numero+a\u00f1o). Resolucion
 * jerarquica: tipo+numero+a\u00f1o exacto -> tipo+numero sin a\u00f1o (ej. "Ley
 * 29459") -> numero+a\u00f1o sin tipo SOLO si es unica en toda la base. Si en
 * cualquier nivel hay mas de una candidata, devuelve `ambigua: true` y no
 * elige ninguna -la vinculacion queda pendiente de un humano en vez de
 * arriesgar un enlace o un duplicado incorrectos. */
async function buscarNormaExistentePorIdentidad(
  tipoNormaCitado: string | null,
  numeroCitado: string | null,
  anioCitado: number | null,
): Promise<{ id: string | null; ambigua: boolean }> {
  const numeroNorm = normalizarNumeroCitado(numeroCitado);
  if (!numeroNorm) return { id: null, ambigua: false };

  const tipoNorm = normalizarTipoNormaCitado(tipoNormaCitado);

  const { data: candidatas } = await supabase
    .from("digemid_normas")
    .select("id, tipo_norma, numero, anio")
    .not("numero", "is", null)
    .range(0, 4999);

  if (!candidatas || candidatas.length === 0) return { id: null, ambigua: false };

  const porNumero = candidatas.filter(
    (fila) => normalizarNumeroCitado(fila.numero) === numeroNorm,
  );
  const porTipoYNumero = tipoNorm
    ? porNumero.filter((f) => normalizarTipoNormaCitado(f.tipo_norma) === tipoNorm)
    : porNumero;

  const elegirUnica = (candidatasNivel: typeof candidatas) => {
    if (candidatasNivel.length === 1) return { id: candidatasNivel[0].id, ambigua: false };
    if (candidatasNivel.length > 1) return { id: null, ambigua: true };
    return null;
  };

  // Nivel 1: tipo + numero + a\u00f1o (cuando la cita trae a\u00f1o)
  if (tipoNorm && anioCitado) {
    const resultado = elegirUnica(porTipoYNumero.filter((f) => f.anio === anioCitado));
    if (resultado) return resultado;
  }

  // Nivel 2: tipo + numero, sin a\u00f1o en la cita
  if (tipoNorm) {
    const resultado = elegirUnica(porTipoYNumero);
    if (resultado) return resultado;
  }

  // Nivel 3: numero + a\u00f1o, sin tipo citado -solo si es unica en TODA la base
  if (anioCitado) {
    const resultado = elegirUnica(porNumero.filter((f) => f.anio === anioCitado));
    if (resultado) return resultado;
  }

  return { id: null, ambigua: false };
}

// --- /normavigencia: cadena de trazabilidad de vigencia -------------------
// Ver docs/ESTADO_VIGENCIA_CALCULO.md y el diseño aprobado para el detalle
// de cada decision. Solo usa relaciones CONFIRMADAS; las pendientes se
// reportan aparte, nunca entran en la cadena.

const LIMITE_PROFUNDIDAD_VIGENCIA = 20;

interface EslabonVigencia {
  origenId: string;
  origenDocumentKey: string;
  afectadaId: string;
  afectadaDocumentKey: string;
  tipoRelacion: string;
  alcance: string | null;
  articulosAfectados: string | null;
  resueltoEn: string | null;
  effectiveDate: string | null;
  fragmentoFuente: string | null;
}

interface CadenaVigencia {
  eslabones: EslabonVigencia[];
  idsVisitados: Set<string>;
  ciclosDetectados: string[];
  truncadoPorProfundidad: boolean;
}

/** Recorre, desde `normaRaizId`, quien afecto a quien via relaciones YA
 * CONFIRMADAS (norma_afectada_id = nodo actual -> norma_origen_id es quien
 * actuo sobre el). Cada norma visitada entra a `idsVisitados` ANTES de
 * encolarse: si una relacion apunta a un id ya visitado, es un ciclo -se
 * registra y esa rama se corta ahi, nunca se sigue-. Ademas de eso, un
 * limite duro de profundidad (LIMITE_PROFUNDIDAD_VIGENCIA) corta cualquier
 * cadena anormalmente larga que el corte de ciclos no hubiera detectado
 * (ej. una cadena real, no ciclica, pero absurdamente extensa por un error
 * de datos). NINGUNA rama se descarta por "elegir una sola": si dos
 * relaciones confirmadas distintas afectan al mismo nodo, ambas quedan en
 * `eslabones`. */
async function construirCadenaVigencia(
  normaRaizId: string,
  normaRaizKey: string,
): Promise<CadenaVigencia> {
  const idsVisitados = new Set<string>([normaRaizId]);
  const eslabones: EslabonVigencia[] = [];
  const ciclosDetectados: string[] = [];
  let truncadoPorProfundidad = false;

  let cola: { id: string; key: string; profundidad: number }[] = [
    { id: normaRaizId, key: normaRaizKey, profundidad: 0 },
  ];

  while (cola.length > 0) {
    const nodo = cola.shift()!;

    if (nodo.profundidad >= LIMITE_PROFUNDIDAD_VIGENCIA) {
      truncadoPorProfundidad = true;
      continue;
    }

    const { data: relaciones } = await supabase
      .from("digemid_norma_relaciones")
      .select(
        "norma_origen_id, norma_origen_document_key, tipo_relacion, alcance, articulos_afectados, fragmento_fuente, resuelto_en, effective_date",
      )
      .eq("norma_afectada_id", nodo.id)
      .eq("estado", "confirmada");

    for (const rel of relaciones ?? []) {
      eslabones.push({
        origenId: rel.norma_origen_id,
        origenDocumentKey: rel.norma_origen_document_key,
        afectadaId: nodo.id,
        afectadaDocumentKey: nodo.key,
        tipoRelacion: rel.tipo_relacion,
        alcance: rel.alcance ?? null,
        articulosAfectados: rel.articulos_afectados ?? null,
        resueltoEn: rel.resuelto_en ?? null,
        effectiveDate: rel.effective_date ?? null,
        fragmentoFuente: rel.fragmento_fuente ?? null,
      });

      if (idsVisitados.has(rel.norma_origen_id)) {
        ciclosDetectados.push(rel.norma_origen_document_key);
        continue;
      }
      idsVisitados.add(rel.norma_origen_id);
      cola.push({ id: rel.norma_origen_id, key: rel.norma_origen_document_key, profundidad: nodo.profundidad + 1 });
    }
  }

  return { eslabones, idsVisitados, ciclosDetectados, truncadoPorProfundidad };
}

/** Verbo para /normavigencia que SI distingue total de parcial en el texto
 * -a diferencia de VERBOS_CONFIRMACION, pensado para el mensaje de
 * confirmacion de UNA sola relacion, donde "derogó a" sin mas calificativo
 * es ambiguo: se puede leer como derogacion total incluso cuando
 * alcance="parcial". Mismo criterio esParcial que calcularEstadoVigencia,
 * para que el texto nunca contradiga el estado_vigencia real que se guardo. */
function describirEfectoConEscala(
  tipoRelacion: string,
  alcance: string | null | undefined,
  articulosAfectados: string | null | undefined,
): string {
  const esParcial = alcance === "parcial" || Boolean(articulosAfectados && articulosAfectados.trim());

  if (tipoRelacion === "deroga") return esParcial ? "derogó parcialmente" : "derogó totalmente";
  if (tipoRelacion === "deja_sin_efecto") return esParcial ? "dejó sin efecto parcialmente" : "dejó sin efecto";
  if (tipoRelacion === "modifica") return esParcial ? "modificó parcialmente" : "modificó";
  if (tipoRelacion === "sustituye") return esParcial ? "sustituyó parcialmente el texto de" : "sustituyó el texto de";
  if (tipoRelacion === "incorpora") return esParcial ? "incorporó contenido parcial en" : "incorporó contenido en";
  return VERBOS_CONFIRMACION[tipoRelacion] ?? tipoRelacion;
}

/** Clave cronologica de un eslabon para ordenar la VISUALIZACION de mas
 * antigua a mas reciente (el recorrido en si va "hacia atras" siguiendo
 * norma_afectada_id -> norma_origen_id, que no es necesariamente el orden
 * de lectura correcto si hay ramas). Prioriza effective_date (fecha de
 * vigencia real declarada en el texto) sobre resuelto_en (fecha en que un
 * humano confirmo la relacion, que puede ser mucho despues de que la norma
 * se publico) -a falta de ambas, ordena al final sin garantia. */
function claveCronologica(eslabon: EslabonVigencia): string {
  return eslabon.effectiveDate ?? eslabon.resueltoEn ?? "9999-99-99";
}

/** Detecta, por norma afectada, si hay mas de una relacion confirmada con
 * un efecto en estado_vigencia DISTINTO (ej. una dice "deroga total" y otra
 * "modifica" sobre la misma norma). Nunca se resuelve solo: se reporta como
 * conflicto para revision legal humana. */
function detectarConflictos(eslabones: EslabonVigencia[]): Map<string, EslabonVigencia[]> {
  const porAfectada = new Map<string, EslabonVigencia[]>();
  for (const e of eslabones) {
    const lista = porAfectada.get(e.afectadaId) ?? [];
    lista.push(e);
    porAfectada.set(e.afectadaId, lista);
  }

  const conflictos = new Map<string, EslabonVigencia[]>();
  for (const [afectadaId, lista] of porAfectada) {
    if (lista.length < 2) continue;
    const efectos = new Set(
      lista.map((e) => calcularEstadoVigencia(e.tipoRelacion, e.alcance, e.articulosAfectados) ?? "sin_efecto"),
    );
    if (efectos.size > 1) conflictos.set(afectadaId, lista);
  }
  return conflictos;
}

async function construirReporteVigenciaNorma(documentKey: string): Promise<string> {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, estado_vigencia, derogacion_analizada, vigencia_norma_fuente, vigencia_observacion")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) {
    return `⚠️ No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`;
  }

  if (!norma.derogacion_analizada) {
    return (
      `⚠️ <b>${escapeHtml(norma.document_key)}</b> todavía no fue analizada por el motor de relaciones ` +
      "normativas. No hay evidencia suficiente para afirmar su vigencia -no se muestra ningún estado " +
      "por defecto. Vuelve a intentar después de que corra el análisis, o revísala manualmente."
    );
  }

  const cadena = await construirCadenaVigencia(norma.id, norma.document_key);
  const conflictos = detectarConflictos(cadena.eslabones);

  const lineas: string[] = [
    `📜 <b>${escapeHtml(norma.document_key)}</b>${norma.titulo ? ` — ${escapeHtml(norma.titulo)}` : ""}`,
  ];

  lineas.push(
    `Estado registrado: <b>${etiquetaVigencia(norma.estado_vigencia)}</b> ` +
      "(según la información cargada en el sistema; no descarta normas posteriores aún no ingresadas).",
  );
  if (norma.vigencia_norma_fuente) {
    lineas.push(`Norma que lo establece: <b>${escapeHtml(norma.vigencia_norma_fuente)}</b>.`);
  }
  if (norma.vigencia_observacion) lineas.push(`Nota: ${escapeHtml(norma.vigencia_observacion)}`);

  if (cadena.eslabones.length === 0) {
    lineas.push("", "No hay relaciones confirmadas que afecten a esta norma. Sin más eslabones que mostrar.");
  } else {
    const ordenados = [...cadena.eslabones].sort((a, b) => claveCronologica(a).localeCompare(claveCronologica(b)));
    const ultima = ordenados[ordenados.length - 1];
    lineas.push(
      `Última modificación conocida: <b>${escapeHtml(ultima.origenDocumentKey)}</b> ` +
        `${describirEfectoConEscala(ultima.tipoRelacion, ultima.alcance, ultima.articulosAfectados)} a ` +
        `${escapeHtml(ultima.afectadaDocumentKey)}` +
        (ultima.resueltoEn ? ` (confirmado ${ultima.resueltoEn.slice(0, 10)})` : ""),
    );

    lineas.push("", "Cadena de trazabilidad (de la más antigua a la más reciente):");
    for (const e of ordenados) {
      const verbo = describirEfectoConEscala(e.tipoRelacion, e.alcance, e.articulosAfectados);
      const detalle = e.articulosAfectados ? ` (art./num. ${escapeHtml(e.articulosAfectados)})` : "";
      const fecha = e.resueltoEn ? ` — confirmado ${e.resueltoEn.slice(0, 10)}` : "";
      lineas.push(
        `${escapeHtml(e.afectadaDocumentKey)} → ${verbo}${detalle} por <b>${escapeHtml(e.origenDocumentKey)}</b>${fecha}`,
      );
    }
  }

  if (cadena.ciclosDetectados.length > 0) {
    lineas.push(
      "",
      `⚠️ Ciclo detectado en la cadena (${escapeHtml(cadena.ciclosDetectados.join(", "))} ya aparecía antes). ` +
        "Esa rama se cortó ahí: revisar manualmente, probablemente hay un error de identidad en los datos.",
    );
  }
  if (cadena.truncadoPorProfundidad) {
    lineas.push(
      "",
      `⚠️ La cadena se cortó por longitud (más de ${LIMITE_PROFUNDIDAD_VIGENCIA} niveles). Revisar manualmente.`,
    );
  }

  if (conflictos.size > 0) {
    lineas.push(
      "",
      "⚗️ <b>Conflicto: hay ramas con efectos jurídicos distintos sobre la misma norma. " +
        "No se resuelve automáticamente, requiere revisión legal humana:</b>",
    );
    for (const [, lista] of conflictos) {
      for (const e of lista) {
        const efecto = calcularEstadoVigencia(e.tipoRelacion, e.alcance, e.articulosAfectados) ?? "sin efecto en vigencia";
        lineas.push(`  - ${escapeHtml(e.origenDocumentKey)} → ${e.tipoRelacion} (${efecto}) a ${escapeHtml(e.afectadaDocumentKey)}`);
      }
    }
  }

  const idsCadena = Array.from(cadena.idsVisitados);
  const { count: totalPendientesRaw } = await supabase
    .from("digemid_norma_relaciones")
    .select("id", { count: "exact", head: true })
    .eq("estado", "pendiente")
    .in("norma_afectada_id", idsCadena);
  const totalPendientes = totalPendientesRaw ?? 0;
  if (totalPendientes > 0) {
    lineas.push(
      "",
      `⚠️ Hay ${totalPendientes} relación(es) pendiente(s) de confirmar sobre normas de esta cadena que ` +
        "podrían cambiar este resultado (usa /derogacionespendientes para revisarlas).",
    );
  }

  return lineas.join("\n");
}

/** Guarda el estado que resulta de una relacion confirmada junto con la norma y
 * la cita que lo sustentan. Un cambio menor no reemplaza a uno mayor. */
async function aplicarEstadoVigencia(normaId: string, nuevo: string, relacion: any): Promise<void> {
  const { data: actual } = await supabase
    .from("digemid_normas")
    .select("estado_vigencia")
    .eq("id", normaId)
    .maybeSingle();
  if (!debeCambiarEstado(actual?.estado_vigencia, nuevo)) return;
  await supabase
    .from("digemid_normas")
    .update({
      estado_vigencia: nuevo,
      vigencia_norma_fuente: relacion.norma_origen_document_key,
      vigencia_cita: relacion.fragmento_fuente,
      vigencia_comprobada_en: new Date().toISOString(),
    })
    .eq("id", normaId);
}

/** Resuelve (confirma o rechaza) una relacion de derogacion/modificacion
 * propuesta por la IA (scripts/detectar_derogaciones_normativa.py). Nunca se
 * aplica sola: siempre pasa por este flujo manual via botones porque un
 * error de la IA aqui significa marcar mal una norma legal. Si la norma
 * afectada no existe todavia en la base, se crea un registro minimo (stub,
 * sin PDF) solo para dejar constancia de que quedo derogada/modificada. */
async function resolverRelacionDerogacion(
  chatId: string,
  messageId: number | undefined,
  relacionId: string,
  accion: "confirmar" | "rechazar",
): Promise<void> {
  const { data: relacion } = await supabase
    .from("digemid_norma_relaciones")
    .select("*")
    .eq("id", relacionId)
    .maybeSingle();

  if (!relacion) {
    await sendMessage(chatId, "⚠️ No encontré esa relación (puede que ya no exista).");
    return;
  }

  if (relacion.estado !== "pendiente") {
    await sendMessage(chatId, `Esta relación ya estaba marcada como "${escapeHtml(relacion.estado)}".`);
    return;
  }

  if (accion === "rechazar") {
    await supabase
      .from("digemid_norma_relaciones")
      .update({ estado: "rechazada", resuelto_por: chatId, resuelto_en: new Date().toISOString() })
      .eq("id", relacionId);

    if (messageId) {
      await editMessage(
        chatId,
        messageId,
        `❌ Rechazado: <b>${escapeHtml(relacion.norma_origen_document_key)}</b> → ${escapeHtml(relacion.descripcion_afectada)}`,
      );
    }
    return;
  }

  let normaAfectadaId: string | null = relacion.norma_afectada_id;
  // undefined = este tipo de relacion no altera el estado de vigencia de la
  // norma citada (solo queda registrada para trazabilidad), O SI la altera
  // pero solo de forma parcial -ver calcularEstadoVigencia, FASE 3-.
  // "Mencion de una norma no es lo mismo que modificarla", y "modificar un
  // articulo no es lo mismo que derogar toda la norma".
  const estadoVigencia = calcularEstadoVigencia(
    relacion.tipo_relacion, relacion.alcance, relacion.articulos_afectados,
  );
  let identidadAmbigua = false;

  if (!normaAfectadaId) {
    const encontrada = await buscarNormaExistentePorIdentidad(
      relacion.tipo_norma_afectada,
      relacion.numero_afectada,
      relacion.anio_afectada,
    );

    if (encontrada.ambigua) {
      // H-08: mas de una norma existente coincide con la identidad citada.
      // Igual que resolver_identidad() en el detector, nunca se elige "la
      // primera": la relacion queda confirmada para trazabilidad pero SIN
      // norma_afectada_id, a la espera de que un humano la vincule.
      identidadAmbigua = true;
    } else if (encontrada.id) {
      normaAfectadaId = encontrada.id;
      if (estadoVigencia) {
        await aplicarEstadoVigencia(normaAfectadaId!, estadoVigencia, relacion);
      }
    } else {
      const documentKeyStub = construirDocumentKeyStub(
        relacion.tipo_norma_afectada,
        relacion.numero_afectada,
        relacion.anio_afectada,
        relacion.descripcion_afectada,
      );

      const { data: normaCreada, error: errorCreacion } = await supabase
        .from("digemid_normas")
        .insert({
          document_key: documentKeyStub,
          tipo_norma: relacion.tipo_norma_afectada,
          numero: relacion.numero_afectada,
          anio: relacion.anio_afectada,
          titulo: relacion.descripcion_afectada,
          has_file: false,
          process_status: "stub_derogada",
          estado_vigencia: estadoVigencia ?? "sin_verificar",
        })
        .select("id")
        .single();

      if (errorCreacion || !normaCreada) {
        await sendMessage(
          chatId,
          `⚠️ No pude crear el registro de "${escapeHtml(relacion.descripcion_afectada)}": ` +
            escapeHtml(errorCreacion?.message ?? "error desconocido"),
        );
        return;
      }

      normaAfectadaId = normaCreada.id;
    }
  } else if (estadoVigencia) {
    await aplicarEstadoVigencia(normaAfectadaId!, estadoVigencia, relacion);
  }

  await supabase
    .from("digemid_norma_relaciones")
    .update({
      estado: "confirmada",
      norma_afectada_id: normaAfectadaId,
      resuelto_por: chatId,
      resuelto_en: new Date().toISOString(),
    })
    .eq("id", relacionId);

  if (messageId) {
    // Misma precision que /normavigencia: "derogó a" sin mas es ambiguo
    // -se puede leer como derogacion total aunque alcance sea parcial-,
    // justo en el mensaje que confirma el efecto sobre la norma real.
    const verbo = describirEfectoConEscala(relacion.tipo_relacion, relacion.alcance, relacion.articulos_afectados);
    const detalleArticulos = relacion.articulos_afectados
      ? ` (art./num. ${escapeHtml(relacion.articulos_afectados)})`
      : "";
    const aviso = identidadAmbigua
      ? "\n\n⚠️ Hay más de una norma existente con ese tipo/número: quedó confirmada pero SIN vincular. Enlázala manualmente cuando identifiques cuál es."
      : "";
    await editMessage(
      chatId,
      messageId,
      `✅ Confirmado: <b>${escapeHtml(relacion.norma_origen_document_key)}</b> ${verbo}${detalleArticulos} a ` +
        `<b>${escapeHtml(relacion.descripcion_afectada)}</b>.${aviso}`,
    );
  }
}

function porcentaje(n: number, total: number): string {
  if (!total) return "0%";
  return `${((n / total) * 100).toFixed(1)}%`;
}

/** Reporte de fidelidad para UNA norma: agrega las señales de calidad ya
 * guardadas por página (quality_score, ocr_confidence, posible_formula,
 * posible_grafico, has_tables, revisado_manual) en un veredicto legible.
 * posible_grafico es una heuristica de imagen embebida (no interpreta el
 * contenido) que solo corre en paginas procesadas de aqui en adelante. */
async function construirReporteEstadoNorma(documentKey: string): Promise<string> {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) {
    return `⚠️ No encontré ninguna norma con document_key "${escapeHtml(documentKey)}".`;
  }

  const { data: paginas, error } = await supabase
    .from("digemid_norma_paginas")
    .select("page_number, quality_score, extraction_method, posible_formula, posible_grafico, revisado_manual, has_tables, tabla_verificada")
    .eq("norma_id", norma.id)
    .order("page_number");

  if (error) {
    return `⚠️ Error al consultar: ${escapeHtml(error.message)}`;
  }
  if (!paginas || !paginas.length) {
    return `⚠️ La norma ${escapeHtml(documentKey)} no tiene páginas registradas todavía.`;
  }

  const total = paginas.length;
  const alta = paginas.filter((p) => (p.quality_score ?? 0) >= 0.85).length;
  const media = paginas.filter((p) => (p.quality_score ?? 0) >= UMBRAL_BAJA_CALIDAD_NORMA && (p.quality_score ?? 0) < 0.85).length;
  const baja = paginas.filter((p) => (p.quality_score ?? 0) < UMBRAL_BAJA_CALIDAD_NORMA).length;
  const bajaSinRevisar = paginas.filter((p) => (p.quality_score ?? 0) < UMBRAL_BAJA_CALIDAD_NORMA && !p.revisado_manual).length;
  const formulas = paginas.filter((p) => p.posible_formula).length;
  const graficos = paginas.filter((p) => p.posible_grafico).length;
  const revisadas = paginas.filter((p) => p.revisado_manual).length;
  const tablas = paginas.filter((p) => p.has_tables).length;
  const tablasSinVerificar = paginas.filter((p) => p.has_tables && !p.tabla_verificada).length;
  const ocr = paginas.filter((p) => (p.extraction_method ?? "").toLowerCase().includes("ocr")).length;

  let veredicto: string;
  let detalle: string;
  if (bajaSinRevisar > 0 || formulas > 0 || graficos > 0) {
    veredicto = "⚠️ Necesita revisión manual";
    detalle = [
      bajaSinRevisar > 0 ? `${bajaSinRevisar} página(s) de calidad muy baja sin revisar` : null,
      formulas > 0 ? `${formulas} página(s) con posible fórmula/notación técnica` : null,
      graficos > 0 ? `${graficos} página(s) con posible gráfico/imagen sin revisar` : null,
    ].filter(Boolean).join(", ") + ".";
  } else if (tablasSinVerificar > 0 || ocr > 0 || media > 0) {
    veredicto = "🟡 Usar con precaución";
    detalle = [
      tablasSinVerificar > 0 ? `${tablasSinVerificar} página(s) con tabla sin verificar` : null,
      ocr > 0 ? `${ocr} página(s) vía OCR` : null,
      media > 0 ? `${media} página(s) de calidad media` : null,
    ].filter(Boolean).join(", ") + ". La IA ya avisa de esto en sus respuestas, pero ningún admin lo confirmó a mano.";
  } else {
    veredicto = "✅ Confiable";
    detalle = tablas > 0
      ? "Todas las tablas ya fueron verificadas a mano y el resto del texto es de calidad alta."
      : "Todo el texto es de calidad alta y no depende de tablas ni OCR. Aun así, ningún admin la ha confirmado con /normarevisar.";
  }

  const lineas = [
    `📊 <b>Estado de fidelidad — ${escapeHtml(documentKey)}</b>`,
    norma.titulo ? escapeHtml(norma.titulo) : "",
    "",
    `Páginas totales: <b>${total}</b>`,
    `Calidad alta (≥0.85): ${alta} (${porcentaje(alta, total)})`,
    `Calidad media (0.5–0.85): ${media} (${porcentaje(media, total)})`,
    `Calidad muy baja (<0.5): ${baja} (${porcentaje(baja, total)})`,
    `Con tablas: ${tablas} (${tablasSinVerificar} sin verificar)`,
    `Extraídas vía OCR: ${ocr} (${porcentaje(ocr, total)})`,
    `Con posible fórmula sin reconstruir: ${formulas}`,
    `Con posible gráfico/imagen sin revisar: ${graficos}`,
    `Revisadas manualmente por un admin: ${revisadas} de ${total} (${porcentaje(revisadas, total)})`,
    "",
    `<b>Veredicto: ${veredicto}</b>`,
    detalle,
    "",
    "⚠️ La detección de gráficos es una heurística nueva (imagen embebida de tamaño razonable, no interpreta el contenido) y solo corre en páginas procesadas de aquí en adelante — si esta norma no se ha reprocesado, el conteo de arriba puede salir en 0 aunque sí tenga gráficos.",
  ];

  if (bajaSinRevisar > 0) {
    lineas.push("", `Usa <code>/normarevisar ${escapeHtml(documentKey)}</code> para corregir las páginas pendientes.`);
  }
  if (tablasSinVerificar > 0) {
    lineas.push("", `Usa <code>/tablarevisar ${escapeHtml(documentKey)}</code> para verificar las tablas pendientes.`);
  }

  return lineas.join("\n");
}

/** Normas con el PDF original ya descargado a Drive (lo que exige la extraccion de texto). */
async function normasConPdfDescargado(): Promise<Set<string>> {
  const conAsset = new Set<string>();
  for (let desde = 0; ; desde += 1000) {
    const { data, error } = await supabase
      .from("digemid_norma_assets")
      .select("norma_id")
      .eq("asset_tipo", "pdf_original")
      .not("drive_file_id", "is", null)
      .order("id")
      .range(desde, desde + 999);
    if (error) throw new Error(error.message);
    for (const f of data ?? []) conAsset.add(f.norma_id);
    if (!data || data.length < 1000) break;
  }
  return conAsset;
}

const MAX_EXTRACCIONES_POR_ORDEN = 5;

/** Lanza desde Telegram la extraccion de texto (con OCR) de las normas que tienen PDF
 * pero les falta texto o tienen paginas esperando OCR. Un workflow por norma. */
async function extraerTextoPendiente(chatId: string, clave?: string): Promise<unknown> {
  const { data: normas, error } = await supabase
    .from("digemid_normas")
    .select("id, document_key, pdf_url, file_storage_path, drive_file_id, error_descarga:raw->text_extraction_last_error->>http_status");
  if (error) return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(error.message)}`);

  const paginasPorNorma = new Map<string, number>();
  const primeraPendiente = new Map<string, number>();
  for (let desde = 0; ; desde += 1000) {
    const { data, error: errPag } = await supabase
      .from("digemid_norma_paginas")
      .select("norma_id, page_number, extraction_method")
      .order("id")
      .range(desde, desde + 999);
    if (errPag) return await sendMessage(chatId, `⚠️ Error al consultar páginas: ${escapeHtml(errPag.message)}`);
    for (const f of data ?? []) {
      paginasPorNorma.set(f.norma_id, (paginasPorNorma.get(f.norma_id) ?? 0) + 1);
      if (f.extraction_method === "pending_ocr") {
        const previa = primeraPendiente.get(f.norma_id);
        if (previa === undefined || f.page_number < previa) primeraPendiente.set(f.norma_id, f.page_number);
      }
    }
    if (!data || data.length < 1000) break;
  }

  let conAsset: Set<string>;
  try {
    conAsset = await normasConPdfDescargado();
  } catch (e) {
    return await sendMessage(chatId, `⚠️ Error al consultar PDFs: ${escapeHtml(String((e as Error).message ?? e))}`);
  }

  const candidatas = (normas ?? []).filter((n: any) => !clave || n.document_key.toUpperCase() === clave.toUpperCase());
  if (clave && !candidatas.length) return await sendMessage(chatId, `No encontré la norma <code>${escapeHtml(clave)}</code>.`);

  const trabajos: { key: string; inicio: number; motivo: string; descargar?: boolean }[] = [];
  const sinPdf: string[] = [];
  const enlaceRoto: string[] = [];
  for (const n of candidatas as any[]) {
    const sinTexto = !paginasPorNorma.has(n.id);
    const pendiente = primeraPendiente.get(n.id);
    if (sinTexto) {
      if (conAsset.has(n.id)) trabajos.push({ key: n.document_key, inicio: 1, motivo: "sin texto" });
      else if (n.pdf_url && n.error_descarga && Number(n.error_descarga) >= 400) enlaceRoto.push(n.document_key);
      else if (n.pdf_url) trabajos.push({ key: n.document_key, inicio: 1, motivo: "falta descargar el PDF", descargar: true });
      else sinPdf.push(n.document_key);
    } else if (pendiente !== undefined && conAsset.has(n.id)) {
      trabajos.push({ key: n.document_key, inicio: pendiente, motivo: "OCR pendiente" });
    }
  }

  trabajos.sort((a, b) => Number(NORMAS_FUENTE_REQUISITOS.includes(b.key)) - Number(NORMAS_FUENTE_REQUISITOS.includes(a.key)));
  const avisoRotas = enlaceRoto.length
    ? `🔗 ${enlaceRoto.length} norma(s) tienen el enlace de DIGEMID roto (error 404/500) y no se pueden bajar solas. ` +
      `Si alguna te importa, sube su PDF con <code>/normapdf CLAVE</code>: ${enlaceRoto.slice(0, 8).map(escapeHtml).join(", ")}${enlaceRoto.length > 8 ? `… (+${enlaceRoto.length - 8})` : ""}`
    : "";

  if (!trabajos.length) {
    return await sendMessage(chatId, [
      "✅ No hay normas con texto o OCR pendiente de extraer por este medio.",
      avisoRotas,
      sinPdf.length ? `Falta subir PDF (<code>/normapdf CLAVE</code>): ${sinPdf.slice(0, 10).map(escapeHtml).join(", ")}${sinPdf.length > 10 ? `… (+${sinPdf.length - 10})` : ""}` : "",
    ].filter(Boolean).join("\n"));
  }

  const lanzados = trabajos.slice(0, MAX_EXTRACCIONES_POR_ORDEN);
  const lineas: string[] = ["🛠️ <b>Extracción de texto</b>", ""];
  for (const t of lanzados) {
    const ok = t.descargar
      ? await dispararWorkflowPoes("digemid-normativa-pdf-download.yml", { mode: "apply", document_key: t.key, force: "true" })
      : await dispararWorkflowPoes("digemid-normativa-text-extraction.yml", {
        mode: "apply",
        document_key: t.key,
        enable_ocr: "true",
        ocr_max_pages: "50",
        start_page: String(t.inicio),
        force: "false",
      });
    lineas.push(`${ok ? "▶️" : "⚠️ no se pudo lanzar"} <b>${escapeHtml(t.key)}</b> (${t.motivo}${t.descargar ? "" : `, desde la pág. ${t.inicio}`})`);
  }
  if (trabajos.length > lanzados.length) {
    lineas.push("", `Quedan ${trabajos.length - lanzados.length} por lanzar: repite <code>/normaextraer</code> en unos minutos.`);
  }
  if (avisoRotas) lineas.push("", avisoRotas);
  lineas.push("", "Tarda unos minutos. Las que dicen «falta descargar» primero bajan el PDF: repite <code>/normaextraer</code> cuando terminen para extraer su texto. Con OCR (tandas de 50 páginas) también repite si queda pendiente. Mira <code>/chequeo</code> para ver el avance.");
  return await sendMessage(chatId, lineas.join("\n"));
}

/** Chequeo general de la base: que falta, que necesita revision y que tanta
 * confianza darle a las respuestas de IA y a la revision de POES. Solo lee. */
const NORMAS_FUENTE_REQUISITOS = ["DS-014-2011-SA", "DS-008-2025-SA", "RM-554-2022-MINSA", "RM-810-2024-MINSA", "RM-1053-2020"];

async function construirChequeoBase(): Promise<string> {
  const { data: normas, error: errNormas } = await supabase
    .from("digemid_normas")
    .select("id, document_key, pdf_url, file_storage_path, drive_file_id, derogacion_analizada, error_descarga:raw->text_extraction_last_error->>http_status");
  if (errNormas) throw new Error(errNormas.message);
  const listaNormas = normas ?? [];

  const conTexto = new Set<string>();
  let pendientesOcr = 0;
  for (let desde = 0; ; desde += 1000) {
    const { data, error } = await supabase
      .from("digemid_norma_paginas")
      .select("norma_id, extraction_method")
      .order("id")
      .range(desde, desde + 999);
    if (error) throw new Error(error.message);
    for (const f of data ?? []) {
      conTexto.add(f.norma_id);
      if (f.extraction_method === "pending_ocr") pendientesOcr += 1;
    }
    if (!data || data.length < 1000) break;
  }

  async function contar(tabla: string, build: (q: any) => any): Promise<number> {
    const { count, error } = await build(supabase.from(tabla).select("id", { count: "exact", head: true }));
    if (error) throw new Error(error.message);
    return count ?? 0;
  }

  const [total, alta, baja, bajaSinRevisar, tablasSinVerificar, reqBorrador, reqValidado, reqDescartado] = await Promise.all([
    contar("digemid_norma_paginas", (q) => q),
    contar("digemid_norma_paginas", (q) => q.gte("quality_score", 0.85)),
    contar("digemid_norma_paginas", (q) => q.lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA)),
    contar("digemid_norma_paginas", (q) => q.lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA).eq("revisado_manual", false)),
    contar("digemid_norma_paginas", (q) => q.eq("has_tables", true).eq("tabla_verificada", false)),
    contar("digemid_poes_requisitos", (q) => q.eq("estado", "borrador")),
    contar("digemid_poes_requisitos", (q) => q.eq("estado", "validado")),
    contar("digemid_poes_requisitos", (q) => q.eq("estado", "descartado")),
  ]);

  const conAssetPdf = await normasConPdfDescargado();
  const sinTexto = listaNormas.filter((n: any) => !conTexto.has(n.id));
  const roto = (n: any) => !conAssetPdf.has(n.id) && n.pdf_url && n.error_descarga && Number(n.error_descarga) >= 400;
  const sinTextoRotas = sinTexto.filter(roto);
  const sinTextoConPdf = sinTexto.filter((n: any) => !roto(n) && (conAssetPdf.has(n.id) || n.pdf_url));
  const sinTextoSinPdf = sinTexto.filter((n: any) => !(conAssetPdf.has(n.id) || n.pdf_url));
  const sinDerogacion = listaNormas.filter((n: any) => !n.derogacion_analizada).length;

  const { count: faltantes } = await supabase
    .from("digemid_normas_faltantes")
    .select("etiqueta", { count: "exact", head: true })
    .eq("estado", "pendiente");

  const { data: reqNormas } = await supabase.from("digemid_poes_requisitos").select("norma_ref");
  const conRequisitos = new Set((reqNormas ?? []).map((r: any) => r.norma_ref));
  const fuentesSinRequisitos = NORMAS_FUENTE_REQUISITOS.filter((k) => !conRequisitos.has(k));

  const pctSinTexto = listaNormas.length ? sinTexto.length / listaNormas.length : 0;
  const pctAlta = total ? alta / total : 0;
  let nivelIa: string;
  if (pctAlta >= 0.8 && pctSinTexto <= 0.05 && bajaSinRevisar === 0) nivelIa = "🟢 ALTO";
  else if (pctAlta >= 0.6 && pctSinTexto <= 0.2) nivelIa = "🟡 MEDIO";
  else nivelIa = "🔴 BAJO";
  const nivelPoes = reqValidado >= 30 ? "🟢 ALTO" : reqValidado > 0 ? "🟡 MEDIO" : "🔴 BAJO (aún sin requisitos validados)";

  const nombres = (arr: any[], n = 8) => arr.slice(0, n).map((x: any) => escapeHtml(x.document_key)).join(", ") + (arr.length > n ? `… (+${arr.length - n})` : "");

  const lineas = [
    "🩺 <b>Chequeo general de la base</b>",
    "",
    `<b>Normas</b>: ${listaNormas.length} registradas, ${total} páginas.`,
    `• Sin texto en la base: <b>${sinTexto.length}</b> (${sinTextoConPdf.length} con PDF/enlace por procesar, ${sinTextoRotas.length} con enlace roto, ${sinTextoSinPdf.length} sin PDF ni enlace)`,
    sinTextoRotas.length ? `   Enlace roto (sube el PDF con /normapdf): ${nombres(sinTextoRotas)}` : "",
    sinTextoConPdf.length ? `   Por extraer: ${nombres(sinTextoConPdf)}` : "",
    sinTextoSinPdf.length ? `   Falta subir PDF (/normapdf): ${nombres(sinTextoSinPdf)}` : "",
    `• Páginas esperando OCR: <b>${pendientesOcr}</b>`,
    `• Calidad muy baja: ${baja} (${bajaSinRevisar} sin revisar) → /normasrevisar`,
    `• Tablas sin verificar: ${tablasSinVerificar} → /tablasrevisar`,
    `• Derogación/modificación sin analizar: ${sinDerogacion} normas`,
    `• Normas citadas por POES que no están registradas: <b>${faltantes ?? 0}</b> → /normasfaltantes`,
    "",
    `<b>Matriz de requisitos</b>: ${reqValidado} validados, ${reqBorrador} borradores, ${reqDescartado} descartados.`,
    reqBorrador ? "• Pendientes de validar → /requisitos" : "",
    fuentesSinRequisitos.length ? `• Normas fuente sin requisitos: ${fuentesSinRequisitos.map(escapeHtml).join(", ")} (falta texto o corrida)` : "",
    "",
    "<b>Nivel de confianza</b>",
    `• Consultas con IA: <b>${nivelIa}</b> — ${porcentaje(alta, total)} de las páginas con calidad alta, ${sinTexto.length} normas sin texto. Las citas literales y artículos se verifican contra el texto; lo que no está en la base la IA no lo puede citar.`,
    `• Revisión de POES: <b>${nivelPoes}</b> — compara contra las normas más parecidas y, solo con requisitos validados, contra la matriz. Siempre es orientativa: la valida el Director Técnico.`,
  ].filter((l) => l !== "");

  const siguiente = sinTextoConPdf.length || pendientesOcr
    ? "Siguiente paso: toca «Extraer texto pendiente» (o /normaextraer)."
    : reqBorrador ? "Siguiente paso: validar requisitos con /requisitos." : "Todo al día.";
  lineas.push("", siguiente);
  return lineas.join("\n");
}

/** Mismo reporte que construirReporteEstadoNorma pero agregado sobre toda la
 * base, usando conteos (head:true) en vez de traer todas las filas. */
async function construirReporteEstadoGlobal(): Promise<string> {
  async function contar(build: (q: any) => any): Promise<number> {
    const base = supabase.from("digemid_norma_paginas").select("id", { count: "exact", head: true });
    const { count, error } = await build(base);
    if (error) throw new Error(error.message);
    return count ?? 0;
  }

  const [total, alta, media, baja, bajaSinRevisar, formulas, graficos, revisadas, tablas, tablasSinVerificar, ocr] = await Promise.all([
    contar((q) => q),
    contar((q) => q.gte("quality_score", 0.85)),
    contar((q) => q.gte("quality_score", UMBRAL_BAJA_CALIDAD_NORMA).lt("quality_score", 0.85)),
    contar((q) => q.lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA)),
    contar((q) => q.lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA).eq("revisado_manual", false)),
    contar((q) => q.eq("posible_formula", true)),
    contar((q) => q.eq("posible_grafico", true)),
    contar((q) => q.eq("revisado_manual", true)),
    contar((q) => q.eq("has_tables", true)),
    contar((q) => q.eq("has_tables", true).eq("tabla_verificada", false)),
    contar((q) => q.ilike("extraction_method", "%ocr%")),
  ]);

  const lineas = [
    "📊 <b>Estado de fidelidad — toda la base</b>",
    "",
    `Páginas totales: <b>${total}</b>`,
    `Calidad alta (≥0.85): ${alta} (${porcentaje(alta, total)})`,
    `Calidad media (0.5–0.85): ${media} (${porcentaje(media, total)})`,
    `Calidad muy baja (<0.5): ${baja} (${porcentaje(baja, total)})`,
    `Con tablas: ${tablas} (<b>${tablasSinVerificar}</b> sin verificar)`,
    `Extraídas vía OCR: ${ocr} (${porcentaje(ocr, total)})`,
    `Con posible fórmula sin reconstruir: ${formulas}`,
    `Con posible gráfico/imagen sin revisar: ${graficos}`,
    `Revisadas manualmente por un admin: <b>${revisadas}</b> de ${total} (${porcentaje(revisadas, total)})`,
    `Calidad muy baja aún sin revisar: ${bajaSinRevisar}`,
    "",
    "⚠️ La detección de gráficos es una heurística nueva (imagen embebida de tamaño razonable) y solo corre en páginas procesadas de aquí en adelante — las páginas ya extraídas antes quedan en 0 hasta que se reprocesen. No interpreta el contenido del gráfico, solo avisa que hay una imagen para revisar a mano.",
    "",
    "Usa <code>/normaestado document_key</code> para el detalle de una norma puntual, <code>/reportenormas</code> para el reporte de todas las normas en un HTML, <code>/normasrevisar</code> para páginas de baja calidad, o <code>/tablasrevisar</code> para tablas sin verificar.",
  ];

  return lineas.join("\n");
}

type FilaResumenNorma = {
  id: string;
  document_key: string;
  titulo: string | null;
  anio: number | null;
  pdf_url: string | null;
  file_storage_path: string | null;
  process_status: string | null;
  total_paginas: number;
  calidad_alta: number;
  calidad_media: number;
  calidad_baja: number;
  calidad_baja_sin_revisar: number;
  tablas_total: number;
  tablas_sin_verificar: number;
  formulas: number;
  graficos: number;
  revisadas_manual: number;
  via_ocr: number;
};

type EstadoNorma = {
  prioridad: number;
  etiqueta: string;
  clase: string;
};

/** Calcula un veredicto de una sola etiqueta por norma para el reporte
 * maestro, en el mismo orden de urgencia con el que un admin deberia
 * atenderlas: primero lo que bloquea totalmente (sin PDF, sin procesar),
 * despues lo que necesita ojo humano (calidad baja, formulas, graficos),
 * despues lo que solo necesita precaucion (tablas/OCR sin verificar),
 * y al final lo ya confiable. Menor prioridad = mas urgente. */
function calcularEstadoNorma(fila: FilaResumenNorma): EstadoNorma {
  const sinPdf = !fila.pdf_url && !fila.file_storage_path;
  const sinProcesar = fila.total_paginas === 0;
  const necesitaRevision = fila.calidad_baja_sin_revisar > 0 || fila.formulas > 0 || fila.graficos > 0;
  const usarConPrecaucion = fila.tablas_sin_verificar > 0 || fila.via_ocr > 0 || fila.calidad_media > 0;

  if (sinPdf) return { prioridad: 0, etiqueta: "🔴 Falta subir PDF", clase: "mal" };
  if (sinProcesar) return { prioridad: 1, etiqueta: "🔴 Sin procesar", clase: "mal" };
  if ((fila.process_status ?? "").includes("error")) {
    return { prioridad: 1, etiqueta: `🔴 Error: ${fila.process_status}`, clase: "mal" };
  }
  if (necesitaRevision) return { prioridad: 2, etiqueta: "⚠️ Necesita revisión manual", clase: "regular" };
  if (usarConPrecaucion) return { prioridad: 3, etiqueta: "🟡 Usar con precaución", clase: "precaucion" };
  return { prioridad: 4, etiqueta: "✅ Confiable", clase: "bien" };
}

/** Reporte maestro de TODAS las normas/reglamentos en un solo HTML: estado
 * de PDF, calidad de texto, tablas, formulas y graficos por norma, para ir
 * levantando observaciones sin tener que consultar norma por norma. */
async function construirReporteMaestroNormas(): Promise<string> {
  const { data, error } = await supabase
    .from("digemid_normas_resumen")
    .select("*")
    .order("document_key");

  if (error) throw new Error(error.message);
  const filas = (data ?? []) as FilaResumenNorma[];

  const conEstado = filas
    .map((f) => ({ fila: f, estado: calcularEstadoNorma(f) }))
    .sort((a, b) => a.estado.prioridad - b.estado.prioridad || a.fila.document_key.localeCompare(b.fila.document_key));

  const resumen = {
    total: filas.length,
    sinPdf: conEstado.filter((x) => x.estado.prioridad === 0).length,
    sinProcesarOError: conEstado.filter((x) => x.estado.prioridad === 1).length,
    necesitaRevision: conEstado.filter((x) => x.estado.prioridad === 2).length,
    precaucion: conEstado.filter((x) => x.estado.prioridad === 3).length,
    confiable: conEstado.filter((x) => x.estado.prioridad === 4).length,
    conTablasPendientes: filas.filter((f) => f.tablas_sin_verificar > 0).length,
    conFormulas: filas.filter((f) => f.formulas > 0).length,
    conGraficos: filas.filter((f) => f.graficos > 0).length,
  };

  const filasHtml = conEstado
    .map(({ fila, estado }) => {
      const pdfTexto = fila.pdf_url || fila.file_storage_path ? "✅" : "❌";
      const calidadTexto = fila.total_paginas
        ? `${porcentaje(fila.calidad_alta, fila.total_paginas)} alta`
        : "—";
      return `
        <tr class="${estado.clase}">
          <td>${escapeHtml(fila.document_key)}</td>
          <td class="titulo">${escapeHtml(fila.titulo ?? "")}</td>
          <td>${fila.anio ?? "—"}</td>
          <td class="centro">${pdfTexto}</td>
          <td class="centro">${fila.total_paginas}</td>
          <td class="centro">${calidadTexto}</td>
          <td class="centro">${fila.tablas_total ? `${fila.tablas_total - fila.tablas_sin_verificar}/${fila.tablas_total}` : "—"}</td>
          <td class="centro">${fila.formulas || "—"}</td>
          <td class="centro">${fila.graficos || "—"}</td>
          <td>${estado.etiqueta}</td>
        </tr>`;
    })
    .join("\n");

  return `<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<title>Reporte maestro — normas DIGEMID</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 2rem; color: #1a1a1a; }
  h1 { font-size: 1.3rem; }
  .tarjetas { display: flex; flex-wrap: wrap; gap: 0.75rem; margin: 1rem 0 1.5rem; }
  .tarjeta { border: 1px solid #ddd; border-radius: 8px; padding: 0.75rem 1rem; min-width: 140px; }
  .tarjeta .num { font-size: 1.4rem; font-weight: bold; display: block; }
  .tarjeta.mal { background: #ffebee; border-color: #ef9a9a; }
  .tarjeta.regular { background: #fff3e0; border-color: #ffcc80; }
  .tarjeta.precaucion { background: #fffde7; border-color: #fff59d; }
  .tarjeta.bien { background: #e8f5e9; border-color: #a5d6a7; }
  table { border-collapse: collapse; width: 100%; font-size: 0.85rem; }
  th, td { border: 1px solid #ddd; padding: 0.4rem 0.6rem; text-align: left; vertical-align: top; }
  th { background: #f5f5f5; position: sticky; top: 0; }
  td.centro { text-align: center; }
  td.titulo { max-width: 320px; }
  tr.mal { background: #fff5f5; }
  tr.regular { background: #fffaf0; }
  tr.precaucion { background: #fffef5; }
  .nota { background: #fff8e1; border: 1px solid #ffe082; padding: 0.75rem; border-radius: 6px; margin-bottom: 1.5rem; }
</style>
</head>
<body>
  <h1>📋 Reporte maestro — todas las normas y reglamentos DIGEMID</h1>
  <p>Generado ${escapeHtml(new Date().toISOString())} · ordenado de más a menos urgente.</p>

  <div class="tarjetas">
    <div class="tarjeta"><span class="num">${resumen.total}</span>normas totales</div>
    <div class="tarjeta mal"><span class="num">${resumen.sinPdf}</span>sin PDF subido</div>
    <div class="tarjeta mal"><span class="num">${resumen.sinProcesarOError}</span>sin procesar / con error</div>
    <div class="tarjeta regular"><span class="num">${resumen.necesitaRevision}</span>necesitan revisión manual</div>
    <div class="tarjeta precaucion"><span class="num">${resumen.precaucion}</span>usar con precaución</div>
    <div class="tarjeta bien"><span class="num">${resumen.confiable}</span>confiables</div>
    <div class="tarjeta"><span class="num">${resumen.conTablasPendientes}</span>con tablas sin verificar</div>
    <div class="tarjeta"><span class="num">${resumen.conFormulas}</span>con posible fórmula</div>
    <div class="tarjeta"><span class="num">${resumen.conGraficos}</span>con posible gráfico</div>
  </div>

  <div class="nota">
    <b>Cómo actuar según la columna "Estado":</b> "Falta subir PDF" → <code>/normapdf clave</code> (ver <code>/normassinpdf</code>).
    "Sin procesar" → espera la corrida automática o revisa <code>process_status</code>.
    "Necesita revisión manual" → <code>/normarevisar clave</code>.
    "Usar con precaución" (tablas sin verificar) → <code>/tablarevisar clave</code>.
    <br><br>
    <b>Sobre "Gráficos":</b> es una heurística de imagen embebida (tamaño razonable, ni logo ni escaneo de página completa) —
    NO interpreta el contenido del gráfico, solo avisa que hay una imagen para que un humano la revise contra el PDF.
    Solo corre en páginas procesadas de aquí en adelante: una norma ya procesada antes de este cambio puede tener
    gráficos reales y aun así mostrar 0 aquí, hasta que se reprocese.
  </div>

  <table>
    <thead>
      <tr>
        <th>Clave</th><th>Título</th><th>Año</th><th>PDF</th><th>Págs.</th>
        <th>Calidad alta</th><th>Tablas (verif/total)</th><th>Fórmulas</th><th>Gráficos</th><th>Estado</th>
      </tr>
    </thead>
    <tbody>${filasHtml}</tbody>
  </table>
</body>
</html>`;
}

/** Guarda el PDF que un admin subio a mano para UNA norma puntual: lo valida,
 * lo sube a Supabase Storage (mismo bucket que usa el respaldo automatico) y
 * deja la norma en cola para que la corrida horaria de
 * extract_normativa_text_simple.py la descargue y extraiga el texto. */
async function manejarPdfManual(
  chatId: string,
  documentKey: string,
  fileId: string,
  fileName: string,
): Promise<Response> {
  const { data: norma } = await supabase
    .from("digemid_normas")
    .select("id, document_key")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (!norma) {
    await sendMessage(
      chatId,
      `⚠️ No encontré ninguna norma con document_key "${escapeHtml(documentKey)}". ` +
        "Verifica el texto del pie de foto (caption) del PDF.",
    );
    return new Response("OK", { status: 200 });
  }

  try {
    const bytes = await descargarArchivoTelegram(fileId);

    const esPdfValido = bytes.length >= 100 &&
      bytes[0] === 0x25 && bytes[1] === 0x50 && bytes[2] === 0x44 && bytes[3] === 0x46; // %PDF

    if (!esPdfValido) {
      await sendMessage(
        chatId,
        `⚠️ El archivo no parece un PDF válido (no empieza con %PDF o es muy pequeño). ` +
          `No se guardó nada para "${escapeHtml(documentKey)}".`,
      );
      return new Response("OK", { status: 200 });
    }

    const nombreSeguro = (fileName || `${documentKey}.pdf`).replace(/[^A-Za-z0-9._-]+/g, "-");
    const rutaObjeto = `normas/${documentKey}/${nombreSeguro}`;

    const { error: errorSubida } = await supabase.storage
      .from(NORMATIVA_STORAGE_BUCKET)
      .upload(rutaObjeto, bytes, { contentType: "application/pdf", upsert: true });

    if (errorSubida) throw errorSubida;

    // URL firmada de 48h: sobra tiempo para que la corrida horaria (cada 1h)
    // la descargue y extraiga el texto; no necesita ser permanente porque
    // file_storage_path ya queda como respaldo durable una vez procesada.
    const { data: firmada, error: errorFirma } = await supabase.storage
      .from(NORMATIVA_STORAGE_BUCKET)
      .createSignedUrl(rutaObjeto, 60 * 60 * 48);

    if (errorFirma || !firmada?.signedUrl) {
      throw errorFirma ?? new Error("No se pudo generar la URL firmada del PDF.");
    }

    await supabase
      .from("digemid_normas")
      .update({
        pdf_url: firmada.signedUrl,
        file_storage_path: rutaObjeto,
        process_status: null,
        updated_at: new Date().toISOString(),
      })
      .eq("id", norma.id);

    await sendMessage(
      chatId,
      `✅ PDF recibido para <b>${escapeHtml(documentKey)}</b>. Quedó en cola: la próxima corrida ` +
        "horaria (máx. 1h) lo descargará, extraerá el texto y te avisará si detecta tablas o baja calidad.",
    );
  } catch (error) {
    console.error("NORMAPDF_UPLOAD_ERROR:", error);
    await sendMessage(
      chatId,
      `⚠️ No pude guardar el PDF de "${escapeHtml(documentKey)}": ${escapeHtml(String(error))}`,
    );
  }

  return new Response("OK", { status: 200 });
}

async function upsertUsuario(update: TelegramUpdate, chatId: string): Promise<{ isNew: boolean }> {
  const from = update.message?.from ?? update.callback_query?.from;

  if (!from) return { isNew: false };

  try {
    const { data: existing } = await supabase
      .from("digemid_bot_usuarios")
      .select("id")
      .eq("telegram_chat_id", chatId)
      .maybeSingle();

    if (existing) {
      // No tocamos "nombre" aqui: /renombrar o /registrarme pueden haberlo
      // personalizado, y no queremos que un mensaje cualquiera lo pise con
      // el nombre de Telegram.
      await supabase
        .from("digemid_bot_usuarios")
        .update({
          telegram_user_id: String(from.id),
          username: from.username ?? null,
          estado: "activo",
          last_seen_at: new Date().toISOString(),
        })
        .eq("telegram_chat_id", chatId);

      return { isNew: false };
    }

    await supabase.from("digemid_bot_usuarios").insert({
      telegram_chat_id: chatId,
      telegram_user_id: String(from.id),
      nombre: from.first_name ?? null,
      username: from.username ?? null,
      estado: "activo",
      last_seen_at: new Date().toISOString(),
    });

    return { isNew: true };
  } catch (_error) {
    // No bloquea la respuesta del bot.
    return { isNew: false };
  }
}

function formatAlertList(title: string, rows: any[]) {
  if (!rows.length) {
    return `${title}\n\n📭 No encontré alertas para esta consulta.`;
  }

  const lines = [title, ""];

  for (const row of rows) {
    lines.push(`🚨 <b>${escapeHtml(row.alert_number)}</b>`);
    lines.push(`📌 ${escapeHtml(row.alert_title)}`);
    lines.push(
      `📅 ${escapeHtml(row.published_date_display ?? row.published_date ?? "Sin fecha")}`,
    );
    lines.push(`🔗 ${escapeHtml(row.detail_url)}`);
    lines.push("");
  }

  lines.push(`✅ Total mostrado: ${rows.length}`);

  return lines.join("\n");
}

function formatAlertDetail(row: any) {
  const pdfUrl = row.drive_file_url || row.drive_download_url || row.pdf_source_url;

  const lines = [
    `🚨 <b>Alerta DIGEMID N.° ${escapeHtml(row.alert_number)}</b>`,
    "",
    "📌 <b>Título:</b>",
    escapeHtml(row.alert_title),
    "",
    `📅 <b>Publicación:</b> ${escapeHtml(row.published_date_display ?? row.published_date ?? "Sin fecha")}`,
    `📋 <b>Estado:</b> ${escapeHtml(row.process_status ?? "Registrada")}`,
    "",
    "📎 <b>Documento:</b>",
    pdfUrl ? "PDF disponible" : "PDF aún no registrado en el sistema",
  ];

  return lines.join("\n");
}

function detailButtons(row: any) {
  const buttons: any[] = [];

  if (row.detail_url) {
    buttons.push([{ text: "🔗 Ver alerta", url: row.detail_url }]);
  }

  const pdfUrl = row.drive_file_url || row.drive_download_url || row.pdf_source_url;

  if (pdfUrl) {
    buttons.push([{ text: "⬇️ Abrir PDF", url: pdfUrl }]);
  }

  buttons.push([{ text: "⬅️ Volver a alertas", callback_data: "menu:alertas" }]);

  return {
    inline_keyboard: buttons,
  };
}

function mainMenuText() {
  return [
    "🤖 <b>RegAlert DIGEMID</b>",
    "",
    "Selecciona una opción:",
  ].join("\n");
}

function helpText(esAdmin = false) {
  const base = [
    "ℹ️ <b>Comandos disponibles</b>",
    "",
    "<b>/start</b>",
    "Inicia el bot y muestra la bienvenida.",
    "",
    "<b>/menu</b>",
    "Muestra el menú principal con botones.",
    "",
    "<b>/ayuda</b>",
    "Muestra esta guía de comandos y opciones.",
    "",
    "<b>/ultimas</b>",
    "Muestra las últimas alertas registradas.",
    "",
    "<b>/hoy</b>",
    "Muestra alertas publicadas hoy.",
    "",
    "<b>/semana</b>",
    "Muestra alertas publicadas oficialmente esta semana usando published_date.",
    "",
    "<b>/mes</b>",
    "Muestra alertas publicadas este mes.",
    "",
    "<b>/recientes</b>",
    "Muestra alertas registradas recientemente en el sistema usando created_at.",
    "",
    "<b>/buscar texto</b>",
    "Busca alertas por palabra clave. Ejemplo: /buscar retiro",
    "",
    "<b>/consulta pregunta</b>",
    "Responde en lenguaje natural citando la alerta/norma fuente. Ejemplo: /consulta que paso con el Opdivo falsificado",
    "",
    "<b>🎙️ Nota de voz</b>",
    "Mándame un audio con tu pregunta y te respondo igual que con /consulta — no hace falta escribir ningún comando.",
    "",
    "<b>🔊 Escuchar respuesta</b>",
    "En respuestas de /consulta (planes básico, consultoría y empresarial) aparece un botón para recibir la misma respuesta en audio.",
    "",
    "<b>/suscribirme nivel</b>",
    "Pide activar un plan pagado (basico, consultoria o empresarial). Ejemplo: /suscribirme basico",
    "",
    "<b>/recargar</b>",
    `Compra ${RECARGA_CONSULTAS} consultas extra por S/${RECARGA_PRECIO}. Se usan solo cuando se te acaba el cupo de tu plan.`,
    "",
    "<b>/pague codigo_de_operacion</b>",
    "Reporta el código de operación de tu Yape luego de pagar un plan. Ejemplo: /pague 000123456",
    "",
    "<b>/registrarme Tu Nombre</b>",
    "Registra el nombre con el que quieres identificarte en tu cuenta o membresía.",
    "",
    "<b>/miperfil</b>",
    "Muestra tu nombre registrado y el estado de tu prueba o plan.",
    "",
    "<b>/detalle 50-2026</b>",
    "Consulta una alerta por número o código.",
    "",
    "<b>/norma RM-1753-2002</b>",
    "Muestra la ficha de una norma y su estado documental.",
    "",
    "<b>/poes</b>",
    "Sube tu POES (manual de procedimientos) en PDF para un análisis orientativo: completitud, vigencia e índice " +
      "contra el cuerpo, y normas citadas. Luego puedes confirmar una revisión más profunda con IA (tiene costo, " +
      "se te muestra el precio antes de cobrar nada).",
    "",
    "<b>/poesavance</b>",
    "Guarda el avance del checklist de tu informe: en el informe toca «Copiar avance» y pega aquí el texto. " +
      "En tu próxima revisión del mismo POES te muestro qué se resolvió y qué persiste.",
    "",
    "📌 <b>Opciones del menú</b>",
    "",
    "<b>🆕 Últimas 5</b>",
    "Muestra las últimas 5 alertas.",
    "",
    "<b>📅 Hoy</b>",
    "Muestra alertas publicadas hoy.",
    "",
    "<b>📆 Semana</b>",
    "Muestra alertas publicadas durante la semana actual.",
    "",
    "<b>🕒 Recientes</b>",
    "Muestra alertas registradas recientemente en la base de datos.",
    "",
    "<b>🗓️ Este mes</b>",
    "Muestra alertas publicadas durante el mes actual.",
    "",
    "<b>🔢 Por número</b>",
    "Permite consultar una alerta por número o código, por ejemplo 50-2026.",
    "",
    "<b>🔎 Buscar por palabra</b>",
    "Permite buscar por texto, producto, laboratorio, lote o término relacionado.",
    "",
    "<b>⬅️ Volver</b>",
    "Regresa al menú anterior o al menú principal.",
    "",
    "<b>💳 Ver planes</b>",
    "Muestra los 3 planes pagados con botones para solicitarlos.",
    "",
    "<b>🪪 Mi perfil</b>",
    "Muestra tu nombre registrado y el estado de tu prueba o plan.",
    "",
    "<b>📝 Registrarme</b>",
    "Te recuerda cómo fijar el nombre con el que te identificas.",
    "",
    "Usa /menu para volver al panel principal.",
  ];

  if (!esAdmin) {
    return base.join("\n");
  }

  const admin = [
    "",
    "🔐 <b>Comandos de administrador</b>",
    "",
    "<b>/activar chat_id [nivel dias metodo_pago]</b>",
    "Activa un plan pagado. Sin nivel/dias, muestra botones rapidos.",
    "",
    "<b>/desactivar chat_id</b>",
    "Cancela la suscripcion de un usuario.",
    "",
    "<b>/usuarios</b>",
    "Resumen: total de usuarios, conteo por estado/nivel y pendientes de pago.",
    "",
    "<b>/membresias</b>",
    "Lista completa de suscripciones con fechas de inicio y fin.",
    "",
    "<b>/directorio</b>",
    "Lista a todos por estado (plan activo, prueba activa, sin continuar, nunca empezó) con botón para enviar recordatorio.",
    "",
    "<b>/ingresos</b>",
    "Ingresos del mes actual, desglosados por plan.",
    "",
    "<b>/invitar telefono [nombre]</b>",
    "Genera un enlace de invitacion para un usuario nuevo (WhatsApp + Telegram).",
    "",
    "<b>/renombrar chat_id nombre</b>",
    "Cambia el nombre mostrado de un usuario.",
    "",
    "<b>/gratis chat_id</b>",
    "Deja a esa persona con acceso gratis permanente (caso manual, sin límite de prueba).",
    "",
    "<b>/pagosyape</b>",
    "Suma los montos reales que los usuarios reportaron con /pague este mes (confirmados y pendientes).",
    "",
    "<b>/saldodeepseek</b>",
    "Consulta al instante el saldo de la API de DeepSeek y proyecta días restantes.",
    "",
    "<b>/revision</b>",
    "Abre la bandeja guiada: norma → tipo de observación → página → paquete PDF + TXT.",
    "",
    "<b>/guia</b>",
    "Muestra el flujo corto de revisión y abre la wiki completa.",
    "",
    "<b>/normasrevisar</b>",
    "Comando técnico legado para listar páginas de baja confiabilidad.",
    "",
    "<b>/normassinpdf</b>",
    "Lista las normas sin PDF confirmado, con botón para subirlo a mano una por una.",
    "",
    "<b>/requisitos</b>",
    "Muestra, uno por uno, los requisitos de POES generados por la IA para que los valides o descartes. Solo los validados se usan en las revisiones.",
    "",
    "<b>/requisitosexportar [CLAVE]</b>",
    "Manda los requisitos de una norma en TXT para revisarlos con ChatGPT; el TXT que te devuelve lo reenvías aquí.",
    "",
    "<b>/normaextraer [CLAVE]</b>",
    "Lanza la extracción de texto y OCR de las normas pendientes (hasta 5 por vez).",
    "",
    "<b>/chequeo</b>",
    "Qué normas faltan o necesitan revisión y qué nivel de confianza tienen la IA y la revisión de POES.",
    "",
    "<b>/poesdiagnostico</b>",
    "Comprueba si el análisis de POES se dispara al instante (token de GitHub) o espera al cron.",
    "",
    "<b>/normasfaltantes</b>",
    "Lista las normas que los POES citan y que no están en la base, de la más citada a la menos citada. " +
      "Con <code>/normasfaltantes descartar LEY 26842</code> sacas una que no corresponde.",
    "",
    "<b>/derogacionespendientes</b>",
    "Vuelve a mandar las relaciones de derogación/modificación detectadas por IA que aún no confirmaste o rechazaste.",
    "",
    "<b>/normapdf document_key</b>",
    "Instrucciones para subir el PDF de una norma puntual (adjunta el PDF con ese mismo comando como caption).",
    "",
    "<b>/normarevisar document_key</b>",
    "Te mando un reporte HTML, el PDF original y una plantilla .txt para corregir el texto. Reenvía la plantilla editada a este chat para actualizar Supabase, sin entrar a la base de datos.",
    "",
    "<b>/tablasrevisar</b>",
    "Lista las normas con tablas cuya correspondencia fila-columna nadie confirmó contra el PDF (texto legible, pero tabla sin verificar).",
    "",
    "<b>/tablarevisar document_key</b>",
    "Igual que /normarevisar pero para tablas: te mando el PDF y la tabla en Markdown extraída. Si está bien, reenvía el archivo sin cambios; si está mal, corrígela y reenvíala.",
    "",
    "<b>/normaestado [document_key]</b>",
    "Reporte de fidelidad: calidad de texto, tablas, OCR, fórmulas y revisión manual. Sin argumento, resume toda la base; con document_key, el detalle de esa norma con un veredicto (confiable / usar con precaución / necesita revisión).",
    "",
    "<b>/normavigencia document_key</b>",
    "Cadena de trazabilidad de vigencia: qué normas confirmadas (nunca pendientes) modificaron/derogaron/etc. a esta, ordenadas de la más antigua a la más reciente. Distingue la última modificación conocida del estado confirmado, avisa si hay ramas con efectos jurídicos distintos (no los resuelve solo) y si hay relaciones pendientes que podrían cambiar el resultado.",
    "",
    "<b>/reportenormas</b>",
    "Reporte maestro en HTML con TODAS las normas: PDF subido o no, páginas procesadas, calidad, tablas/fórmulas/gráficos pendientes, ordenado de más a menos urgente. Ábrelo en un navegador, no en un editor de texto.",
    "",
    "<b>/actualizarcomandos</b>",
    "Refresca el menú \"/\" nativo de Telegram (se actualiza solo en cada deploy, pero puedes forzarlo aquí).",
  ];

  return [...base, ...admin].join("\n");
}

function getLimaDateParts() {
  const formatter = new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/Lima",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    weekday: "short",
  });

  const parts = formatter.formatToParts(new Date());
  const year = parts.find((part) => part.type === "year")?.value ?? "1970";
  const month = parts.find((part) => part.type === "month")?.value ?? "01";
  const day = parts.find((part) => part.type === "day")?.value ?? "01";
  const weekdayLabel = parts.find((part) => part.type === "weekday")?.value ?? "Mon";

  const weekdayMap: Record<string, number> = {
    Mon: 1,
    Tue: 2,
    Wed: 3,
    Thu: 4,
    Fri: 5,
    Sat: 6,
    Sun: 7,
  };

  return {
    isoDate: `${year}-${month}-${day}`,
    isoWeekday: weekdayMap[weekdayLabel] ?? 1,
  };
}

function shiftIsoDate(isoDate: string, days: number) {
  const [year, month, day] = isoDate.split("-").map(Number);
  const utcDate = new Date(Date.UTC(year, month - 1, day));
  utcDate.setUTCDate(utcDate.getUTCDate() + days);
  return utcDate.toISOString().slice(0, 10);
}

function getCurrentWeekBounds() {
  const { isoDate, isoWeekday } = getLimaDateParts();
  const weekStart = shiftIsoDate(isoDate, -(isoWeekday - 1));
  const weekEnd = shiftIsoDate(weekStart, 6);

  return { weekStart, weekEnd };
}

function getCurrentMonthBoundsLima() {
  const { isoDate } = getLimaDateParts();
  const [year, month] = isoDate.split("-").map(Number);
  const startIso = `${year}-${String(month).padStart(2, "0")}-01`;
  const nextIso = new Date(Date.UTC(year, month, 1)).toISOString().slice(0, 10);

  return { startIso, nextIso };
}

function formatWeekAlertList(rows: any[], total: number, shownLimit: number) {
  const title = "📅 <b>Alertas DIGEMID de esta semana</b>";

  if (!rows.length) {
    return [
      title,
      "",
      "No se encontraron alertas publicadas esta semana.",
      "",
      "Puedes probar con /ultimas.",
    ].join("\n");
  }

  const lines = [title, ""];

  if (total > shownLimit) {
    lines.push(`Mostrando las últimas ${shownLimit} alertas de esta semana.`);
    lines.push("");
  }

  rows.forEach((row, index) => {
    lines.push(`${index + 1}. <b>Alerta DIGEMID N° ${escapeHtml(row.document_key)}</b>`);
    lines.push(`Fecha: ${escapeHtml(row.published_date_display ?? row.published_date ?? "Sin fecha")}`);
    lines.push(`Estado: ${escapeHtml(row.process_status ?? "Sin estado")}`);
    lines.push(`Sección: ${escapeHtml(row.source_section ?? "Sin sección")}`);

    if (row.title) {
      lines.push(`Título: ${escapeHtml(row.title)}`);
    }

    if (row.file_url) {
      lines.push(`PDF: ${escapeHtml(row.file_url)}`);
    }

    if (row.detail_url) {
      lines.push(`Detalle: ${escapeHtml(row.detail_url)}`);
    }

    lines.push("");
  });

  lines.push(`Total: ${total} ${total === 1 ? "alerta encontrada." : "alertas encontradas."}`);

  return lines.join("\n");
}

function formatCreatedAtSimple(value: string | null | undefined) {
  if (!value) {
    return "Sin fecha";
  }

  const date = new Date(value);

  if (Number.isNaN(date.getTime())) {
    return String(value);
  }

  return new Intl.DateTimeFormat("es-PE", {
    timeZone: "America/Lima",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  }).format(date);
}

function formatRecentAlertList(rows: any[]) {
  const title = "🕒 <b>Alertas registradas recientemente</b>";

  if (!rows.length) {
    return [
      title,
      "",
      "No se encontraron alertas registradas en los últimos 7 días.",
      "",
      "Puedes probar con /ultimas o /semana.",
    ].join("\n");
  }

  const lines = [title, ""];

  rows.forEach((row, index) => {
    lines.push(`${index + 1}. <b>Alerta DIGEMID N° ${escapeHtml(row.document_key)}</b>`);
    lines.push(`Fecha publicada: ${escapeHtml(row.published_date_display ?? row.published_date ?? "Sin fecha")}`);
    lines.push(`Registrada: ${escapeHtml(formatCreatedAtSimple(row.created_at))}`);
    lines.push(`Estado: ${escapeHtml(row.process_status ?? "Sin estado")}`);
    lines.push(`Sección: ${escapeHtml(row.source_section ?? "Sin sección")}`);

    if (row.title) {
      lines.push(`Título: ${escapeHtml(row.title)}`);
    }

    if (row.file_url) {
      lines.push(`PDF: ${escapeHtml(row.file_url)}`);
    }

    if (row.detail_url) {
      lines.push(`Detalle: ${escapeHtml(row.detail_url)}`);
    }

    lines.push("");
  });

  lines.push(`Total: ${rows.length} ${rows.length === 1 ? "alerta encontrada." : "alertas encontradas."}`);

  return lines.join("\n");
}

const ALERT_SELECT =
  "id, alert_number, alert_title, published_date, published_date_display, detail_url, pdf_source_url, drive_file_url, drive_download_url, telegram_file_id, process_status";
const WEEK_ALERT_SELECT =
  "id, document_key, title, published_date, published_date_display, source_section, file_url, detail_url, telegram_file_id, process_status";
const RECENT_ALERT_SELECT =
  "id, document_key, title, published_date, published_date_display, created_at, source_section, file_url, detail_url, telegram_file_id, process_status";
const NORMATIVE_SELECT =
  "id, document_key, title, source_section, published_date, published_date_display, detail_url, file_url, process_status, created_at";

// document_key/alert_number tiene forma "99-2026": ordenar esa columna como
// texto rompe el orden numerico apenas hay numeros de distinta cantidad de
// digitos (ej. "100-2026" queda antes que "93-2026" porque "1" < "9"). Esta
// funcion extrae el numero inicial para poder ordenar/desempatar de forma
// numerica real.
function numeroAlertaOrdenable(valor: string | null | undefined): number {
  if (!valor) return -1;
  const match = valor.match(/^(\d+)/);
  return match ? parseInt(match[1], 10) : -1;
}

// DIGEMID suele publicar varias alertas con la misma published_date (y el
// pipeline las inserta en un unico upsert, con el mismo created_at hasta el
// microsegundo). Ordenar solo por published_date deja esos empates sin
// desempate: Postgres puede devolver cualquier subconjunto de ese grupo al
// aplicar LIMIT, por lo que alertas reales (ej. la 99-2026) pueden quedar
// arbitrariamente afuera de "Ultimas alertas" aunque esten bien registradas.
// Se sobre-consulta y se ordena en memoria por (published_date, numero de
// alerta) para que el corte final sea determinista y muestre siempre las de
// numero mas alto dentro de cada fecha empatada.
function ordenarPorFechaYNumero(rows: any[]): any[] {
  return [...rows].sort((a, b) => {
    if (a.published_date !== b.published_date) {
      return a.published_date < b.published_date ? 1 : -1;
    }
    return numeroAlertaOrdenable(b.alert_number) - numeroAlertaOrdenable(a.alert_number);
  });
}

async function getLatestAlerts(limit = 5) {
  const fetchLimit = Math.max(limit * 6, 30);

  const { data, error } = await supabase
    .from("digemid_alertas_v")
    .select(ALERT_SELECT)
    .order("published_date", { ascending: false })
    .limit(fetchLimit);

  if (error) throw error;

  return ordenarPorFechaYNumero(data ?? []).slice(0, limit);
}

async function getTodayAlerts() {
  const today = new Date().toISOString().slice(0, 10);

  const { data, error } = await supabase
    .from("digemid_alertas_v")
    .select(ALERT_SELECT)
    .eq("published_date", today);

  if (error) throw error;

  return ordenarPorFechaYNumero(data ?? []);
}

async function getMonthAlerts() {
  const now = new Date();
  const start = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), 1));
  const next = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth() + 1, 1));

  const startIso = start.toISOString().slice(0, 10);
  const nextIso = next.toISOString().slice(0, 10);

  const { data, error } = await supabase
    .from("digemid_alertas_v")
    .select(ALERT_SELECT)
    .gte("published_date", startIso)
    .lt("published_date", nextIso)
    .order("published_date", { ascending: false })
    .limit(20);

  if (error) throw error;

  return data ?? [];
}

async function getAlertasSemana(limit = 10) {
  const { weekStart, weekEnd } = getCurrentWeekBounds();

  const { data, error, count } = await supabase
    .from("digemid_documentos")
    .select(WEEK_ALERT_SELECT, { count: "exact" })
    .eq("source_type", "alerta")
    .not("published_date", "is", null)
    .gte("published_date", weekStart)
    .lte("published_date", weekEnd)
    .order("published_date", { ascending: false })
    .order("document_key", { ascending: false })
    .limit(limit);

  if (error) throw error;

  return {
    rows: data ?? [],
    total: count ?? (data?.length ?? 0),
    weekStart,
    weekEnd,
  };
}

async function getRecentAlerts(limit = 10) {
  const sevenDaysAgoIso = new Date(Date.now() - 7 * 24 * 60 * 60 * 1000).toISOString();

  const { data, error } = await supabase
    .from("digemid_documentos")
    .select(RECENT_ALERT_SELECT)
    .eq("source_type", "alerta")
    .gte("created_at", sevenDaysAgoIso)
    .order("created_at", { ascending: false })
    .order("published_date", { ascending: false })
    .order("document_key", { ascending: false })
    .limit(limit);

  if (error) throw error;

  return data ?? [];
}

async function searchAlerts(query: string) {
  const cleanQuery = query.trim();
  const limit = 10;
  const fetchLimit = Math.max(limit * 4, 40);

  const { data, error } = await supabase
    .from("digemid_alertas_v")
    .select(ALERT_SELECT)
    .ilike("alert_title", `%${cleanQuery}%`)
    .order("published_date", { ascending: false })
    .limit(fetchLimit);

  if (error) throw error;

  return ordenarPorFechaYNumero(data ?? []).slice(0, limit);
}

// document_key de normativa es "PREFIJO-numero[-anio]" (RM-793-2025,
// DS-13-2022, LEY-31091, ...) y documento_tipo/documento_subtipo solo viven
// dentro de "raw" (no llegan como columna): el prefijo del document_key es
// la forma confiable de mostrar Ley/Decreto/Resolucion en la lista.
const NORMATIVA_TIPO_POR_PREFIJO: Record<string, string> = {
  LEY: "Ley",
  DS: "Decreto Supremo",
  DL: "Decreto Legislativo",
  DU: "Decreto de Urgencia",
  RM: "Resolución Ministerial",
  RD: "Resolución Directoral",
  RS: "Resolución Suprema",
};

const NORMATIVA_TIPO_POR_SECCION: Record<string, string> = {
  "normas-legales": "Norma Legal",
  "resolucion-ministerial": "Resolución Ministerial",
  "decreto-supremo": "Decreto Supremo",
};

function tipoNormativa(row: any): string {
  const prefijo = String(row.document_key ?? "").split("-")[0]?.toUpperCase();
  if (prefijo && NORMATIVA_TIPO_POR_PREFIJO[prefijo]) {
    return NORMATIVA_TIPO_POR_PREFIJO[prefijo];
  }
  return NORMATIVA_TIPO_POR_SECCION[row.source_section] ?? "Documento normativo";
}

// id es uuid (no correlaciona con el orden de insercion) y un mismo lote
// diario se registra en un unico upsert, con created_at identico entre si:
// se ordena por fecha de publicacion y se desempata por created_at y, como
// ultimo recurso para que el corte sea siempre el mismo, por id. Ver
// ordenarPorFechaYNumero: mismo problema de fondo (LIMIT sobre un empate sin
// desempate deja el resultado a criterio arbitrario de Postgres), pero aqui
// no hay un numero comparable entre tipos (una Ley y un Decreto Supremo del
// mismo dia no tienen un orden natural entre si).
async function getLatestNormativa(limit = 8) {
  const fetchLimit = Math.max(limit * 6, 40);

  const { data, error } = await supabase
    .from("digemid_documentos")
    .select(NORMATIVE_SELECT)
    .eq("source_type", "normativa")
    .order("published_date", { ascending: false })
    .limit(fetchLimit);

  if (error) throw error;

  const rows = [...(data ?? [])].sort((a, b) => {
    if (a.published_date !== b.published_date) {
      return a.published_date < b.published_date ? 1 : -1;
    }
    if (a.created_at !== b.created_at) {
      return a.created_at < b.created_at ? 1 : -1;
    }
    return a.id < b.id ? 1 : a.id > b.id ? -1 : 0;
  });

  // DIGEMID a veces lista la misma norma bajo dos secciones (ej.
  // normas-legales y resolucion-ministerial); como el document_key de
  // respaldo se arma por seccion, quedan como dos filas para el mismo
  // documento real. Se colapsan por detail_url para no listarla dos veces.
  const detallesVistos = new Set<string>();
  const filasUnicas = rows.filter((row) => {
    const detalle = row.detail_url;
    if (detalle) {
      if (detallesVistos.has(detalle)) return false;
      detallesVistos.add(detalle);
    }
    return true;
  });

  return filasUnicas.slice(0, limit);
}

function formatNormativaList(title: string, rows: any[]) {
  if (!rows.length) {
    return `${title}\n\n📭 No encontré normativa para esta consulta.`;
  }

  const lines = [title, ""];

  for (const row of rows) {
    lines.push(`📜 <b>${escapeHtml(tipoNormativa(row))} ${escapeHtml(row.document_key)}</b>`);
    if (row.title) {
      lines.push(escapeHtml(row.title));
    }
    lines.push(
      `📅 ${escapeHtml(row.published_date_display ?? row.published_date ?? "Sin fecha")}`,
    );
    // Un solo link, no los dos: el link de la pagina web de DIGEMID se cae
    // o se reorganiza con el tiempo mas seguido que el PDF directo, asi que
    // se prefiere el PDF cuando existe en vez de mostrar ambos.
    const link = row.file_url || row.detail_url;
    lines.push(`${row.file_url ? "📄" : "🔗"} ${escapeHtml(link)}`);
    lines.push("");
  }

  lines.push(`✅ Total mostrado: ${rows.length}`);
  lines.push(
    "ℹ️ Detección automática por título/metadata; el contenido aún no pasa por el proceso de verificación de fidelidad.",
  );

  return lines.join("\n");
}

async function searchConsultaChunks(
  query: string,
  _intent?: ConsultaIntent,
  originalQuestion = query,
  limit = 4,
) {
  const plan = buildThematicRetrievalPlan(originalQuestion, query);
  if (plan) {
    const results = await Promise.all(plan.queries.map(async (thematicQuery) => {
      const { data, error } = await supabase.rpc("buscar_paginas_texto", {
        query_texto: thematicQuery,
        limite: plan.candidateLimit,
      });
      if (error) throw error;
      return data ?? [];
    }));
    const selected = rankThematicEvidence(
      plan.theme,
      results.flat(),
      Math.min(limit, plan.evidenceLimit),
    );
    return await hydrateConsultaChunks(supabase, selected);
  }
  // buscar_paginas_texto filtra palabras vacias y ordena por relevancia -
  // websearch_to_tsquery exige que aparezcan todas las palabras, lo cual
  // falla con preguntas en lenguaje natural (ej. "que paso con...").
  const { data, error } = await supabase.rpc("buscar_paginas_texto", {
    query_texto: query,
    limite: limit,
  });

  if (error) throw error;

  return await hydrateConsultaChunks(supabase, data ?? []);
}

// /consulta busca por relevancia de texto (buscar_paginas_texto), no por
// fecha/orden/conteo: para preguntas tipo "cual es la ultima alerta",
// "que salio esta semana" o "cuantas alertas hay este mes" esa busqueda
// devuelve la pagina cuyo contenido calza mejor con esas palabras sueltas,
// no el dato real, y la IA narra ese resultado como si lo fuera. Estas
// preguntas se detectan aqui (por texto o por voz, ya que la voz reusa este
// mismo camino) y se resuelven con las mismas consultas ordenadas/contadas
// que usan /ultimas, /hoy, /semana y /mes, en vez de pasar por la IA.
function normalizarTexto(texto: string): string {
  return texto
    .toLowerCase()
    .normalize("NFD")
    .replace(/[\u0300-\u036f]/g, "");
}

function ambitoTemporalAlertas(pregunta: string): "hoy" | "semana" | "mes" | null {
  const texto = normalizarTexto(pregunta);

  if (/\bhoy\b/.test(texto)) return "hoy";
  if (/\b(esta semana|semana)\b/.test(texto)) return "semana";
  if (/\b(este mes|del mes|\bmes\b)\b/.test(texto)) return "mes";

  return null;
}

function esConsultaDeUltimasAlertas(pregunta: string): boolean {
  const texto = normalizarTexto(pregunta);

  const mencionaAlertas = /alerta/.test(texto);
  const pideRecencia = /\b(ultima|ultimas|ultimo|ultimos|reciente|recientes|nueva|nuevas|nuevo|nuevos)\b/.test(texto);

  return mencionaAlertas && pideRecencia;
}

// Si la pregunta usa singular ("la ultima alerta", "una alerta reciente") se
// entiende que pide solo 1, no el listado completo de 5 que usa /ultimas;
// si menciona un numero explicito ("las 3 ultimas") se respeta ese numero.
function limiteAlertasSolicitado(pregunta: string): number {
  const texto = normalizarTexto(pregunta);

  const numeroExplicito = texto.match(/\b([1-9]|10)\b/);
  if (numeroExplicito) {
    return parseInt(numeroExplicito[1], 10);
  }

  const esPlural = /\b(ultimas|ultimos|recientes|nuevas|nuevos)\b/.test(texto);
  if (esPlural) return 5;

  const esSingular = /\b(ultima|ultimo|reciente|nueva|nuevo)\b/.test(texto);
  if (esSingular) return 1;

  return 5;
}

// Solo intercepta "cuantas alertas ..." cuando ademas trae un ambito de
// fecha explicito (hoy/semana/mes): sin eso, "cuantas alertas hay sobre
// tal medicamento" es una pregunta de contenido real que si necesita la
// busqueda semantica, no un conteo.
function esConsultaDeConteoAlertas(pregunta: string): boolean {
  const texto = normalizarTexto(pregunta);

  const preguntaCuantas = /\bcuant[oa]s?\b/.test(texto);
  const mencionaAlertas = /alerta/.test(texto);

  return preguntaCuantas && mencionaAlertas && ambitoTemporalAlertas(pregunta) !== null;
}

const UMBRAL_CONTEXTO_BAJA_CALIDAD = 0.5;
const UMBRAL_CONTEXTO_MEDIA_CALIDAD = 0.85;

/** Advertencias de confiabilidad para un bloque de contexto, a partir de las
 * senales que ya calcula la extraccion (quality_score, has_tables,
 * posible_formula, revisado_manual) pero que hasta ahora se quedaban solo en
 * el flujo de revision manual de admin y nunca llegaban a la IA que responde
 * /consulta. Sin esto, la IA citaba paginas OCR de baja confianza o tablas
 * aplanadas a texto corrido con la misma seguridad que contenido verificado. */
function advertenciasDelBloque(chunk: any): string[] {
  // La vigencia es independiente de si la transcripcion fue revisada: una
  // norma derogada sigue derogada aunque su OCR ya este verificado, asi que
  // esta advertencia va ANTES del corte por revisado_manual de abajo.
  const advertencias: string[] = [];

  const vigencia = advertenciaVigencia(chunk.estado_vigencia, chunk.vigencia_norma_fuente);
  if (vigencia) advertencias.push(vigencia);

  if (chunk.revisado_manual) return advertencias;

  if (
    chunk.ocr_used === true ||
    String(chunk.extraction_method ?? "").toLowerCase().includes("ocr")
  ) {
    advertencias.push("transcripcion obtenida por OCR, no verificada por un humano");
  }

  if (chunk.quality_score != null && chunk.quality_score < UMBRAL_CONTEXTO_BAJA_CALIDAD) {
    advertencias.push(
      "transcripcion de BAJA confiabilidad (posible error de OCR/lectura), no verificada por un humano",
    );
  } else if (chunk.quality_score != null && chunk.quality_score < UMBRAL_CONTEXTO_MEDIA_CALIDAD) {
    advertencias.push("transcripcion de confiabilidad media, no verificada por un humano");
  }

  if (chunk.has_tables) {
    advertencias.push(
      "esta pagina contiene una tabla; el texto de abajo esta aplanado y puede no reflejar bien la correspondencia fila-columna",
    );
  }

  if (chunk.posible_formula) {
    advertencias.push(
      "esta pagina puede contener una formula o notacion tecnica que la transcripcion no reconstruye con fidelidad",
    );
  }

  return advertencias;
}

function buildConsultaContext(chunks: any[]) {
  return chunks
    .map((chunk) => {
      const thematicMetadata = formatEvidenceChronology(chunk);
      const headerParts = ["Documento " + chunk.document_key, chunk.title];
      if (!thematicMetadata) {
        headerParts.push(chunk.published_date ?? "sin fecha");
      }
      headerParts.push(`pagina ${chunk.page_number}`);
      if (chunk.articulo_solicitado) headerParts.push(`texto del articulo ${chunk.articulo_solicitado}`);
      const bloque = [`[${headerParts.join(" - ")}]`];
      if (thematicMetadata) bloque.push(thematicMetadata);

      const advertencias = advertenciasDelBloque(chunk);
      if (advertencias.length) {
        bloque.push(`ADVERTENCIA DE CONFIABILIDAD: ${advertencias.join("; ")}.`);
      }

      bloque.push(chunk.text_content);
      bloque.push(`Link oficial: ${chunk.detail_url}`);
      return bloque.join("\n");
    })
    .join("\n\n---\n\n");
}

/** Respuesta final de /consulta: la IA elegida en CONSULTA_IA, con DeepSeek de respaldo. */
async function responderConsulta(userContent: string): Promise<string> {
  const ia = IA_CONSULTA;
  if (!ia) return await callDeepseek(userContent);
  return await conRespaldo(
    () => ia(CONSULTA_SYSTEM_PROMPT, userContent),
    () => callDeepseek(userContent),
  );
}

async function callDeepseek(userContent: string): Promise<string> {
  const response = await fetch("https://api.deepseek.com/chat/completions", {
    method: "POST",
    headers: {
      "Authorization": `Bearer ${DEEPSEEK_API_KEY}`,
      "Content-Type": "application/json",
    },
    body: JSON.stringify({
      ...MODELO_DEEPSEEK,
      messages: [
        { role: "system", content: CONSULTA_SYSTEM_PROMPT },
        { role: "user", content: userContent },
      ],
      max_tokens: 1024,
    }),
  });

  if (!response.ok) {
    throw new Error(`DeepSeek error ${response.status}: ${await response.text()}`);
  }

  const data = await response.json();
  return data.choices?.[0]?.message?.content ?? "";
}

async function callGemini(userContent: string): Promise<string> {
  const response = await fetch(
    `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${GEMINI_API_KEY}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        system_instruction: { parts: [{ text: CONSULTA_SYSTEM_PROMPT }] },
        contents: [{ role: "user", parts: [{ text: userContent }] }],
        generationConfig: { maxOutputTokens: 1024 },
      }),
    },
  );

  if (!response.ok) {
    throw new Error(`Gemini error ${response.status}: ${await response.text()}`);
  }

  const data = await response.json();
  const parts = data.candidates?.[0]?.content?.parts ?? [];
  return parts.map((p: any) => p.text ?? "").join("");
}

/** Detecta que la pregunta pide especificamente el contenido de una tabla,
 * cuadro, anexo, grafico o imagen: son justo los casos donde el texto ya
 * extraido (aplanado por OCR/pdfplumber) es menos confiable, asi que ahi
 * conviene el costo extra de mandarle el PDF real a un modelo con vision en
 * vez de conformarse con el texto plano. */
function preguntaPideVerificacionVisual(pregunta: string): boolean {
  const normalizada = normalizarTexto(pregunta);
  return /\b(tabla|cuadro|anexo|grafico|imagen|figura|diagrama|escala de (infraccion|sancion))/.test(normalizada);
}

/** Tope de tamaño del PDF para mandarlo inline a Gemini: la API acepta
 * datos inline hasta ~20MB en la request; se deja margen para el resto del
 * payload en vez de pegarle justo al limite. */
const MAX_BYTES_PDF_INLINE = 18 * 1024 * 1024;

/** Codifica un ArrayBuffer a base64 en bloques: hacerlo de una sola pasada
 * con String.fromCharCode(...bytes) revienta el limite de argumentos de la
 * funcion para un PDF de varios MB. */
function arrayBufferABase64(buffer: ArrayBuffer): string {
  const bytes = new Uint8Array(buffer);
  const TAMANO_BLOQUE = 8192;
  let binario = "";
  for (let i = 0; i < bytes.length; i += TAMANO_BLOQUE) {
    binario += String.fromCharCode(...bytes.subarray(i, i + TAMANO_BLOQUE));
  }
  return btoa(binario);
}

/** Le manda el PDF real (no el texto ya extraido) a Gemini como documento
 * nativo: a diferencia del OCR/pdfplumber de la extraccion, un modelo con
 * vision SI puede leer una tabla con celdas combinadas o describir un
 * grafico, porque esta viendo el render real de la pagina. Devuelve null
 * (nunca lanza) si el PDF no esta disponible, es muy grande, o la llamada
 * falla — es un complemento opcional a la respuesta de texto, no un
 * requisito. */
// C-01: conservada, pero /consulta no la invoca. El PDF completo no permite
// garantizar que el modelo reciba únicamente las páginas admitidas por safety.
async function intentarVerificacionVisual(norma: any, question: string): Promise<string | null> {
  const pdfUrl = norma.pdf_url || norma.source_url;
  if (!pdfUrl || !GEMINI_API_KEY) return null;

  try {
    const respuestaPdf = await fetch(pdfUrl);
    if (!respuestaPdf.ok) return null;

    const buffer = await respuestaPdf.arrayBuffer();
    if (buffer.byteLength === 0 || buffer.byteLength > MAX_BYTES_PDF_INLINE) return null;

    const base64Pdf = arrayBufferABase64(buffer);
    const systemPrompt =
      "Eres un asistente que responde preguntas sobre tablas, cuadros, anexos o graficos de un " +
      "documento oficial de DIGEMID (Peru), mirando el PDF real adjunto. Cita la pagina exacta. " +
      "Si la tabla tiene celdas combinadas, describe la combinacion en vez de fingir una grilla " +
      "simple. Si no encuentras lo que se pregunta en el documento, dilo explicitamente.";

    const response = await fetch(
      `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${GEMINI_API_KEY}`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          system_instruction: { parts: [{ text: systemPrompt }] },
          contents: [{
            role: "user",
            parts: [
              { inline_data: { mime_type: "application/pdf", data: base64Pdf } },
              { text: `Documento: ${norma.document_key}\n\nPregunta: ${question}` },
            ],
          }],
          generationConfig: { maxOutputTokens: 1024 },
        }),
      },
    );

    if (!response.ok) return null;

    const data = await response.json();
    const parts = data.candidates?.[0]?.content?.parts ?? [];
    const texto = parts.map((p: any) => p.text ?? "").join("").trim();
    return texto || null;
  } catch (error) {
    console.error("Verificacion visual del PDF falló (se sigue con la respuesta de texto):", error);
    return null;
  }
}

function consultaSources(chunks: any[]) {
  const seen = new Set<string>();
  const sources: { documentKey: string; url: string; page: number }[] = [];

  for (const chunk of chunks) {
    if (!chunk.detail_url || seen.has(chunk.detail_url)) continue;
    seen.add(chunk.detail_url);
    sources.push({
      documentKey: chunk.document_key,
      url: chunk.detail_url,
      page: chunk.page_number ?? 0,
    });
  }

  return sources;
}

async function suggestSimilarAlerts(question: string, limit = 3) {
  const { data, error } = await supabase.rpc("sugerir_alertas_similares", {
    query_texto: question,
    limite: limit,
  });

  if (error) throw error;

  return (data ?? []) as {
    document_key: string;
    title: string;
    published_date: string;
    detail_url: string;
  }[];
}

function getLimaStartOfDayIso(): string {
  // Lima (America/Lima) es UTC-5 todo el año, sin horario de verano.
  const { isoDate } = getLimaDateParts();
  return `${isoDate}T05:00:00.000Z`;
}

// Las consultas pagadas con recarga no gastan el cupo del plan.
const SIN_RECARGA = "raw->>recarga.is.null,raw->>recarga.neq.true";

/** Consultas respondidas con IA hoy. Con chatId, las de esa persona; sin el,
 * las de todos los que no pagan. No cuentan los rechazos por limite, los
 * errores ni las preguntas resueltas sin IA. */
async function contarConsultasHoy(chatId?: string): Promise<number> {
  let query = supabase
    .from("digemid_bot_consultas")
    .select("id", { count: "exact", head: true })
    .eq("command", "/consulta")
    .eq("status", "ok")
    .gte("created_at", getLimaStartOfDayIso());

  query = chatId
    ? query.eq("telegram_chat_id", chatId).or(SIN_RECARGA)
    : query.or("raw->>nivel.is.null,raw->>nivel.in.(gratis,prueba)");

  const { count, error } = await query;

  if (error) throw error;

  return count ?? 0;
}

async function getNivelUsuario(chatId: string): Promise<string> {
  const { data, error } = await supabase
    .from("digemid_suscripciones")
    .select("nivel, estado, fecha_fin")
    .eq("telegram_chat_id", chatId)
    .maybeSingle();

  if (error || !data || data.estado !== "activo") {
    return "gratis";
  }

  if (data.fecha_fin && data.fecha_fin < getLimaDateParts().isoDate) {
    return "gratis";
  }

  return data.nivel;
}

type EstadoAcceso = {
  legado: boolean;
  pruebaEstado: string | null;
  pruebaVigente: boolean; // prueba activa y dentro de sus PRUEBA_IA_DIAS
  nivelPagado: string | null; // nivel real si tiene una suscripcion pagada activa
};

async function getEstadoAcceso(chatId: string): Promise<EstadoAcceso> {
  const { data: usuario } = await supabase
    .from("digemid_bot_usuarios")
    .select("plan_gratis_legado, prueba_estado, prueba_inicio")
    .eq("telegram_chat_id", chatId)
    .maybeSingle();

  const nivel = await getNivelUsuario(chatId);

  // El vencimiento por tiempo se verifica aqui mismo, sin esperar al proceso
  // diario que cierra las pruebas, para que el dia 6 ya no haya consultas.
  const inicioPrueba = usuario?.prueba_inicio ? Date.parse(usuario.prueba_inicio) : NaN;
  const dentroDePlazo = Number.isNaN(inicioPrueba) ||
    Date.now() - inicioPrueba < PRUEBA_IA_DIAS * 24 * 60 * 60 * 1000;

  return {
    legado: usuario?.plan_gratis_legado ?? false,
    pruebaEstado: usuario?.prueba_estado ?? null,
    pruebaVigente: usuario?.prueba_estado === "activa" && dentroDePlazo,
    nivelPagado: nivel !== "gratis" ? nivel : null,
  };
}

function tieneAccesoActivo(estado: EstadoAcceso): boolean {
  return estado.legado || estado.pruebaVigente || Boolean(estado.nivelPagado);
}

/** Cupo diario de consultas con IA segun como tiene acceso la persona:
 * plan pagado = el de su nivel; plan gratis heredado (casos manuales) = el
 * cupo "gratis" de siempre; prueba nueva = PRUEBA_IA_CONSULTAS_DIA. */
function limiteDiarioUsuario(chatId: string, estado: EstadoAcceso): number | null {
  if (estado.nivelPagado) {
    return limiteDiarioPlan(estado.nivelPagado);
  }
  if (estado.legado || isAdmin(chatId)) return NIVEL_LIMITES_DIARIOS.gratis;
  return PRUEBA_IA_CONSULTAS_DIA;
}

type Cupo = {
  restantes: number; // del plan o la prueba, sin contar la recarga
  tope: number;
  motivo: "dia" | "ventana" | "semana";
  liberaEn: Date | null;
  recarga: number; // consultas extra; solo se consulta con el cupo agotado
};

async function getCupo(chatId: string, estado: EstadoAcceso): Promise<Cupo> {
  const limite = limiteDiarioUsuario(chatId, estado);
  let cupo: Omit<Cupo, "recarga">;

  if (limite === null) {
    const { data, error } = await supabase
      .from("digemid_bot_consultas")
      .select("created_at")
      .eq("telegram_chat_id", chatId)
      .eq("command", "/consulta")
      .eq("status", "ok")
      .or(SIN_RECARGA)
      .gte("created_at", new Date(Date.now() - SEMANA_MS).toISOString())
      .order("created_at", { ascending: false })
      .limit(1000);

    if (error) throw error;
    cupo = estadoVentana((data ?? []).map((fila) => new Date(fila.created_at)), new Date());
  } else {
    const usadas = await contarConsultasHoy(chatId);
    cupo = { restantes: Math.max(0, limite - usadas), tope: limite, motivo: "dia", liberaEn: null };
  }

  const recarga = cupo.restantes === 0 && estado.nivelPagado ? await getSaldoRecarga(chatId) : 0;
  return { ...cupo, recarga };
}

async function getSaldoRecarga(chatId: string): Promise<number> {
  const [pagos, gastadas] = await Promise.all([
    supabase
      .from("digemid_pagos_yape")
      .select("nivel")
      .eq("chat_id", chatId)
      .eq("estado", "confirmado")
      .like("nivel", "recarga:%"),
    supabase
      .from("digemid_bot_consultas")
      .select("id", { count: "exact", head: true })
      .eq("telegram_chat_id", chatId)
      .eq("command", "/consulta")
      .eq("status", "ok")
      .eq("raw->>recarga", "true"),
  ]);

  if (pagos.error) throw pagos.error;
  if (gastadas.error) throw gastadas.error;

  return saldoRecarga((pagos.data ?? []).map((pago) => pago.nivel), gastadas.count ?? 0);
}

function formatMomentoLima(fecha: Date): string {
  return fecha.toLocaleString("es-PE", {
    timeZone: "America/Lima",
    weekday: "long",
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
  });
}

function textoCupoAgotado(cupo: Cupo): string {
  if (cupo.motivo === "dia") {
    return `⚠️ Usaste tus <b>${cupo.tope}</b> consultas de hoy. Vuelven mañana.`;
  }
  const periodo = cupo.motivo === "semana" ? "de los últimos 7 días" : "de este bloque de 5 horas";
  const cuando = cupo.liberaEn ? ` Puedes volver a consultar el <b>${formatMomentoLima(cupo.liberaEn)}</b>.` : "";
  return `⚠️ Usaste tus <b>${cupo.tope}</b> consultas ${periodo}.${cuando}`;
}

function pieCupo(cupo: Cupo, nivelPagado: string | null): string {
  if (cupo.restantes === 0) {
    return `\n\n<i>Usaste una consulta de tu recarga. Te quedan ${Math.max(0, cupo.recarga - 1)}.</i>`;
  }

  const restantes = cupo.restantes - 1;
  const periodo = cupo.motivo === "dia" ? "hoy" : cupo.motivo === "semana" ? "esta semana" : "en este bloque de 5 horas";
  let pie = `\n\n<i>Te quedan ${restantes} de ${cupo.tope} consultas ${periodo}.</i>`;
  if (restantes === 0) {
    pie += nivelPagado
      ? `\n💡 ¿Necesitas más? Escribe /recargar para sumar ${RECARGA_CONSULTAS} consultas por S/${RECARGA_PRECIO}.`
      : "\n💡 ¿Necesitas más? Escribe <code>/suscribirme basico</code>";
  }
  return pie;
}

async function consultaIaLabel(chatId: string): Promise<string> {
  const estado = await getEstadoAcceso(chatId);

  if (!tieneAccesoActivo(estado)) {
    return "🤖 Consulta IA (activar prueba)";
  }

  const cupo = await getCupo(chatId, estado);

  return `🤖 Consulta IA (quedan ${cupo.restantes || cupo.recarga})`;
}

function formatResumenUsuarios(totalUsuarios: number, suscripciones: any[]): string {
  const hoy = getLimaDateParts().isoDate;

  const conteoPorEstado: Record<string, number> = {};
  const conteoPorNivel: Record<string, number> = {};
  const pendientes: any[] = [];

  for (const sub of suscripciones) {
    const vencida = sub.estado === "activo" && sub.fecha_fin && sub.fecha_fin < hoy;
    const estadoEfectivo = vencida ? "vencido" : sub.estado;

    conteoPorEstado[estadoEfectivo] = (conteoPorEstado[estadoEfectivo] ?? 0) + 1;

    if (estadoEfectivo === "activo") {
      conteoPorNivel[sub.nivel] = (conteoPorNivel[sub.nivel] ?? 0) + 1;
    }

    if (estadoEfectivo === "pendiente_pago" || estadoEfectivo === "vencido") {
      pendientes.push({ ...sub, estadoEfectivo });
    }
  }

  const lines = [
    "👥 <b>Resumen de usuarios</b>",
    "",
    `Usuarios que han usado el bot: <b>${totalUsuarios}</b>`,
    `Suscripciones registradas: <b>${suscripciones.length}</b>`,
    "",
    "<b>Por estado</b>",
    `✅ Activos: ${conteoPorEstado.activo ?? 0}`,
    `⏳ Pendientes de pago: ${conteoPorEstado.pendiente_pago ?? 0}`,
    `⚠️ Vencidos: ${conteoPorEstado.vencido ?? 0}`,
    `🚫 Cancelados: ${conteoPorEstado.cancelado ?? 0}`,
  ];

  const nivelesPagados = ["basico", "consultoria", "empresarial"].filter(
    (nivel) => conteoPorNivel[nivel],
  );

  if (nivelesPagados.length) {
    lines.push("", "<b>Activos por nivel</b>");
    for (const nivel of nivelesPagados) {
      lines.push(`• ${escapeHtml(nivel)}: ${conteoPorNivel[nivel]}`);
    }
  }

  lines.push("", "<b>Pendientes de seguimiento</b>");

  if (!pendientes.length) {
    lines.push("✅ Nadie pendiente de pago o vencido por ahora.");
  } else {
    for (const sub of pendientes.slice(0, 20)) {
      const etiqueta = sub.estadoEfectivo === "vencido" ? "venció" : "pendiente desde";
      const referencia = sub.telegram_username
        ? `@${sub.telegram_username}`
        : sub.telegram_chat_id;

      lines.push(
        `• <code>${escapeHtml(referencia)}</code> — ${escapeHtml(sub.nivel)} (${etiqueta} ${escapeHtml(sub.fecha_fin ?? "sin fecha")})`,
      );
    }

    if (pendientes.length > 20) {
      lines.push(`… y ${pendientes.length - 20} más.`);
    }
  }

  return lines.join("\n");
}

function referenciaUsuario(sub: any, nombresPorChatId: Map<string, string>): string {
  const nombre = nombresPorChatId.get(sub.telegram_chat_id);

  if (nombre) return nombre;
  if (sub.telegram_username) return `@${sub.telegram_username}`;

  return sub.telegram_chat_id;
}

function formatMembresias(suscripciones: any[], nombresPorChatId: Map<string, string>): string {
  const hoy = getLimaDateParts().isoDate;

  const grupos: Record<string, any[]> = {
    activo: [],
    pendiente_pago: [],
    vencido: [],
    cancelado: [],
  };

  for (const sub of suscripciones) {
    const vencida = sub.estado === "activo" && sub.fecha_fin && sub.fecha_fin < hoy;
    const estadoEfectivo = vencida ? "vencido" : sub.estado;
    (grupos[estadoEfectivo] ?? (grupos[estadoEfectivo] = [])).push(sub);
  }

  const lines = ["📋 <b>Membresías</b>", ""];

  const secciones: [string, string][] = [
    ["activo", "✅ Activas"],
    ["pendiente_pago", "⏳ Pendientes de pago"],
    ["vencido", "⚠️ Vencidas"],
    ["cancelado", "🚫 Canceladas"],
  ];

  for (const [clave, titulo] of secciones) {
    const items = grupos[clave] ?? [];
    if (!items.length) continue;

    lines.push(`<b>${titulo}</b>`);
    for (const sub of items) {
      const referencia = referenciaUsuario(sub, nombresPorChatId);
      lines.push(
        `• <b>${escapeHtml(referencia)}</b> — ${escapeHtml(sub.nivel)} · ${escapeHtml(sub.fecha_inicio ?? "?")} → ${escapeHtml(sub.fecha_fin ?? "sin fecha")}`,
      );
    }
    lines.push("");
  }

  if (!suscripciones.length) {
    lines.push("Todavía no hay ninguna suscripción registrada.");
  }

  return lines.join("\n").trimEnd();
}

function nombreDirectorio(persona: any): string {
  return persona.nombre || (persona.username ? `@${persona.username}` : persona.telegram_chat_id);
}

function formatDirectorio(
  personas: any[],
  subPorChatId: Map<string, { nivel: string; estado: string; fecha_fin: string | null }>,
  hoy: string,
): { texto: string; candidatos: { chatId: string; nombre: string }[] } {
  const gratisPermanente: any[] = [];
  const conPlanActivo: { persona: any; sub: any }[] = [];
  const enPruebaActiva: any[] = [];
  const lapsos: { persona: any; motivo: string }[] = [];
  const sinNada: any[] = [];

  for (const persona of personas) {
    const sub = subPorChatId.get(persona.telegram_chat_id);
    let estadoEfectivo: string | null = null;

    if (sub) {
      const vencida = sub.estado === "activo" && sub.fecha_fin && sub.fecha_fin < hoy;
      estadoEfectivo = vencida ? "vencido" : sub.estado;
    }

    if (estadoEfectivo === "activo") {
      // Un plan pagado activo manda siempre, incluso si la cuenta tambien
      // quedo marcada como gratis_legado (ej. usuarios grandfathered que
      // despues se suscribieron a un plan real).
      conPlanActivo.push({ persona, sub });
    } else if (persona.prueba_estado === "activa") {
      enPruebaActiva.push(persona);
    } else if (persona.plan_gratis_legado) {
      gratisPermanente.push(persona);
    } else if (estadoEfectivo === "vencido") {
      lapsos.push({ persona, motivo: `plan ${sub!.nivel} vencido (${sub!.fecha_fin ?? "sin fecha"})` });
    } else if (estadoEfectivo === "cancelado") {
      lapsos.push({ persona, motivo: `plan ${sub!.nivel} cancelado` });
    } else if (estadoEfectivo === "pendiente_pago") {
      lapsos.push({ persona, motivo: `pidió plan ${sub!.nivel} pero no completó el pago` });
    } else if (persona.prueba_estado === "finalizada") {
      lapsos.push({ persona, motivo: "terminó su prueba gratuita sin suscribirse" });
    } else {
      sinNada.push(persona);
    }
  }

  const lines = ["🗂 <b>Directorio de usuarios</b>", ""];

  lines.push(`<b>♾️ Gratis permanente — caso manual (${gratisPermanente.length})</b>`);
  if (!gratisPermanente.length) {
    lines.push("Nadie por ahora.");
  } else {
    for (const persona of gratisPermanente) {
      lines.push(`• ${escapeHtml(nombreDirectorio(persona))}`);
    }
  }
  lines.push("");

  lines.push(`<b>✅ Con plan activo (${conPlanActivo.length})</b>`);
  if (!conPlanActivo.length) {
    lines.push("Nadie por ahora.");
  } else {
    for (const { persona, sub } of conPlanActivo) {
      lines.push(`• <b>${escapeHtml(nombreDirectorio(persona))}</b> — ${escapeHtml(sub.nivel)} hasta ${escapeHtml(sub.fecha_fin ?? "sin fecha")}`);
    }
  }
  lines.push("");

  lines.push(`<b>🎁 En prueba gratuita activa (${enPruebaActiva.length})</b>`);
  if (!enPruebaActiva.length) {
    lines.push("Nadie por ahora.");
  } else {
    for (const persona of enPruebaActiva) {
      lines.push(`• <b>${escapeHtml(nombreDirectorio(persona))}</b> — prueba de IA activa`);
    }
  }
  lines.push("");

  lines.push(`<b>⏳ Sin continuar — candidatos a recordatorio (${lapsos.length})</b>`);
  if (!lapsos.length) {
    lines.push("Nadie por ahora.");
  } else {
    for (const { persona, motivo } of lapsos) {
      lines.push(`• <b>${escapeHtml(nombreDirectorio(persona))}</b> — ${escapeHtml(motivo)}`);
    }
  }
  lines.push("");

  lines.push(`<b>💤 Nunca empezaron prueba ni plan (${sinNada.length})</b>`);
  if (!sinNada.length) {
    lines.push("Nadie por ahora.");
  } else {
    for (const persona of sinNada) {
      lines.push(`• ${escapeHtml(nombreDirectorio(persona))}`);
    }
  }

  if (lapsos.length) {
    lines.push("", "Toca un botón abajo para enviarle un recordatorio amigable con sus opciones de plan.");
  }

  const candidatos = lapsos.map(({ persona }) => ({
    chatId: persona.telegram_chat_id as string,
    nombre: nombreDirectorio(persona),
  }));

  return { texto: lines.join("\n").trimEnd(), candidatos };
}

function formatIngresos(altas: any[], startIso: string): string {
  const desglose: Record<string, { cantidad: number; subtotal: number }> = {};
  let total = 0;

  for (const sub of altas) {
    const precio = NIVEL_PRECIOS[sub.nivel] ?? 0;
    if (!desglose[sub.nivel]) desglose[sub.nivel] = { cantidad: 0, subtotal: 0 };
    desglose[sub.nivel].cantidad += 1;
    desglose[sub.nivel].subtotal += precio;
    total += precio;
  }

  const mesLabel = new Date(`${startIso}T12:00:00Z`).toLocaleDateString("es-PE", {
    month: "long",
    year: "numeric",
    timeZone: "America/Lima",
  });

  const lines = [
    `💰 <b>Ingresos de ${escapeHtml(mesLabel)}</b>`,
    "",
    `<b>Total: S/ ${total.toFixed(2)}</b>`,
    "",
  ];

  const nivelesOrden = ["basico", "consultoria", "empresarial"];
  const huboAltas = nivelesOrden.some((nivel) => desglose[nivel]);

  if (!huboAltas) {
    lines.push("Todavía no hay altas ni renovaciones pagadas este mes.");
  } else {
    lines.push("<b>Por plan</b>");
    for (const nivel of nivelesOrden) {
      const info = desglose[nivel];
      if (!info) continue;
      lines.push(
        `• ${escapeHtml(nivel)}: ${info.cantidad} × S/ ${NIVEL_PRECIOS[nivel]} = <b>S/ ${info.subtotal.toFixed(2)}</b>`,
      );
    }
  }

  return lines.join("\n");
}

function formatPagosYape(pagos: any[], startIso: string): string {
  let totalConfirmado = 0;
  let totalPendiente = 0;
  let countConfirmado = 0;
  let countPendiente = 0;
  let countRechazado = 0;

  for (const pago of pagos) {
    const monto = Number(pago.monto_esperado) || 0;
    if (pago.estado === "confirmado") {
      totalConfirmado += monto;
      countConfirmado += 1;
    } else if (pago.estado === "pendiente") {
      totalPendiente += monto;
      countPendiente += 1;
    } else if (pago.estado === "rechazado") {
      countRechazado += 1;
    }
  }

  const mesLabel = new Date(`${startIso}T12:00:00Z`).toLocaleDateString("es-PE", {
    month: "long",
    year: "numeric",
    timeZone: "America/Lima",
  });

  return [
    `💸 <b>Pagos Yape reportados de ${escapeHtml(mesLabel)}</b>`,
    "",
    `<b>Confirmados: S/ ${totalConfirmado.toFixed(2)}</b> (${countConfirmado} pago${countConfirmado === 1 ? "" : "s"})`,
    `Pendientes de verificar: S/ ${totalPendiente.toFixed(2)} (${countPendiente})`,
    `Rechazados: ${countRechazado}`,
    "",
    "Nota: esto suma los montos que los usuarios reportaron con /pague. " +
      "Es distinto de /ingresos, que calcula según planes activados × precio de lista.",
  ].join("\n");
}

async function consultarSaldoDeepseek(): Promise<{ balanceUsd: number | null; isAvailable: boolean; raw: any }> {
  const response = await fetch("https://api.deepseek.com/user/balance", {
    headers: { Authorization: `Bearer ${DEEPSEEK_API_KEY}` },
  });

  const data = await response.json();

  if (!response.ok) {
    throw new Error(`DeepSeek balance error ${response.status}: ${JSON.stringify(data)}`);
  }

  const infos = data.balance_infos ?? [];
  const usd = infos.find((info: any) => info.currency === "USD") ?? infos[0];
  const balanceUsd = usd ? Number(usd.total_balance) : null;
  const isAvailable = Boolean(data.is_available ?? (balanceUsd !== null && balanceUsd > 0));

  return { balanceUsd, isAvailable, raw: data };
}

async function guardarSnapshotSaldoDeepseek(balanceUsd: number | null, isAvailable: boolean, raw: any): Promise<void> {
  try {
    await supabase.from("deepseek_balance_historial").insert({
      balance_usd: balanceUsd,
      is_available: isAvailable,
      raw,
    });
  } catch (error) {
    console.error("No se pudo guardar snapshot de saldo DeepSeek:", error);
  }
}

async function proyectarDiasRestantesDeepseek(balanceActual: number): Promise<number | null> {
  const desde = new Date();
  desde.setDate(desde.getDate() - 14);

  const { data: historial, error } = await supabase
    .from("deepseek_balance_historial")
    .select("checked_at, balance_usd")
    .gte("checked_at", desde.toISOString())
    .order("checked_at", { ascending: true });

  if (error || !historial) return null;

  const filtrado = historial.filter((row: any) => row.balance_usd !== null);
  if (filtrado.length < 2) return null;

  let ultimoIndiceRecarga = -1;
  for (let i = 1; i < filtrado.length; i++) {
    if (filtrado[i].balance_usd > filtrado[i - 1].balance_usd) {
      ultimoIndiceRecarga = i;
    }
  }

  const tramo = ultimoIndiceRecarga >= 0 ? filtrado.slice(ultimoIndiceRecarga) : filtrado;
  if (tramo.length < 2) return null;

  const primero = tramo[0];
  const ultimo = tramo[tramo.length - 1];

  const diasTranscurridos =
    (new Date(ultimo.checked_at).getTime() - new Date(primero.checked_at).getTime()) / 86_400_000;
  const consumoTotal = primero.balance_usd - ultimo.balance_usd;

  if (diasTranscurridos <= 0 || consumoTotal <= 0) return null;

  const consumoDiarioPromedio = consumoTotal / diasTranscurridos;
  return balanceActual / consumoDiarioPromedio;
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = "";
  const chunkSize = 0x8000;
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize));
  }
  return btoa(binary);
}

/** Descarga cualquier archivo de Telegram (voz, documento) como bytes crudos. */
async function descargarArchivoTelegram(fileId: string): Promise<Uint8Array> {
  const fileInfoResponse = await fetch(`${TELEGRAM_API}/getFile?file_id=${fileId}`);
  const fileInfo = await fileInfoResponse.json();

  if (!fileInfo.ok) {
    throw new Error(`No se pudo obtener el archivo: ${JSON.stringify(fileInfo)}`);
  }

  const filePath = fileInfo.result.file_path as string;
  const fileResponse = await fetch(`https://api.telegram.org/file/bot${TELEGRAM_BOT_TOKEN}/${filePath}`);

  if (!fileResponse.ok) {
    throw new Error(`No se pudo descargar el archivo (status ${fileResponse.status}).`);
  }

  return new Uint8Array(await fileResponse.arrayBuffer());
}

/**
 * Descarga una nota de voz de Telegram y la transcribe con Gemini (entiende
 * audio de forma nativa, sin sumar una libreria/proveedor nuevo). Se le pide
 * transcripcion literal, no un resumen, para no perder matices de la
 * pregunta antes de que entre al mismo pipeline de busqueda+respuesta que
 * usa /consulta.
 */
async function transcribirNotaDeVoz(fileId: string): Promise<string> {
  if (!GEMINI_API_KEY) {
    throw new Error("Falta GEMINI_API_KEY para transcribir audio.");
  }

  const audioBuffer = await descargarArchivoTelegram(fileId);
  const audioBase64 = bytesToBase64(audioBuffer);

  const response = await fetch(
    `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${GEMINI_API_KEY}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        contents: [
          {
            role: "user",
            parts: [
              {
                text:
                  "Transcribe este audio en español de forma literal, palabra por palabra, " +
                  "sin traducir ni resumir ni agregar comentarios. Devuelve unicamente el texto transcrito.",
              },
              { inline_data: { mime_type: "audio/ogg", data: audioBase64 } },
            ],
          },
        ],
        generationConfig: { maxOutputTokens: 512 },
      }),
    },
  );

  if (!response.ok) {
    throw new Error(`Gemini (transcripción) error ${response.status}: ${await response.text()}`);
  }

  const data = await response.json();
  const parts = data.candidates?.[0]?.content?.parts ?? [];
  return parts.map((p: any) => p.text ?? "").join("").trim();
}

const PROMPT_REFORMULACION_CONSULTA =
  "Eres un asistente que reformula preguntas de usuarios en una consulta de " +
  "busqueda de texto breve y precisa. Responde UNICAMENTE con la consulta " +
  "reformulada (maximo 12 palabras, terminos legales/tecnicos concretos en " +
  "español), sin explicaciones, sin comillas, sin texto adicional.";

/** Reescribe la pregunta en una consulta mas apta para buscar_paginas_texto,
 * para que preguntas vagas o mal formuladas encuentren paginas que una
 * busqueda literal de esas palabras no encontraria. Si falla (o no hay
 * proveedor configurado), se sigue con la pregunta original: es una ayuda,
 * no un requisito. No reutiliza callDeepseek/callGemini porque esas usan
 * CONSULTA_SYSTEM_PROMPT fijo; esta llamada necesita su propio prompt. */
// C-01: conservada, pero /consulta busca la pregunta original para no invocar
// un modelo antes de recuperar y evaluar su evidencia documental.
async function reformularConsultaParaBusqueda(question: string): Promise<string> {
  try {
    if (DEEPSEEK_API_KEY) {
      const response = await fetch("https://api.deepseek.com/chat/completions", {
        method: "POST",
        headers: {
          "Authorization": `Bearer ${DEEPSEEK_API_KEY}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          ...MODELO_DEEPSEEK,
          messages: [
            { role: "system", content: PROMPT_REFORMULACION_CONSULTA },
            { role: "user", content: question },
          ],
          max_tokens: 60,
        }),
      });

      if (response.ok) {
        const data = await response.json();
        const texto = data.choices?.[0]?.message?.content?.trim();
        if (texto) return texto;
      }
    } else if (GEMINI_API_KEY) {
      const response = await fetch(
        `https://generativelanguage.googleapis.com/v1beta/models/${GEMINI_MODEL}:generateContent?key=${GEMINI_API_KEY}`,
        {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            system_instruction: { parts: [{ text: PROMPT_REFORMULACION_CONSULTA }] },
            contents: [{ role: "user", parts: [{ text: question }] }],
            generationConfig: { maxOutputTokens: 60 },
          }),
        },
      );

      if (response.ok) {
        const data = await response.json();
        const parts = data.candidates?.[0]?.content?.parts ?? [];
        const texto = parts.map((p: any) => p.text ?? "").join("").trim();
        if (texto) return texto;
      }
    }
  } catch (error) {
    console.error("No se pudo reformular la consulta, se usa la pregunta original:", error);
  }

  return question;
}

/** Tope de paginas que se envian al modelo para UNA norma puntual: evita que
 * una ley larga dispare un costo/latencia absurdos en una sola consulta. */
const MAX_PAGINAS_NORMA_PUNTUAL = 25;

/** Trae una norma puntual por su document_key exacto, con su contenido real
 * (digemid_norma_paginas) y sus relaciones normativas conocidas
 * (digemid_norma_relaciones, en ambos sentidos) para que el modelo pueda
 * responder tambien "que mas debo tener en cuenta" y no solo "que dice este
 * articulo". */
async function getNormaConContenido(documentKey: string, intent?: ConsultaIntent) {
  const { data: norma, error: errorNorma } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, fecha_publicacion, source_url, pdf_url, estado_vigencia, vigencia_norma_fuente")
    .eq("document_key", documentKey)
    .maybeSingle();

  if (errorNorma) throw errorNorma;
  if (!norma) return null;

  const pageColumns = "page_number, source_asset_id, text_normalized, text_raw, quality_score, revisado_manual, has_tables, posible_formula, tabla_verificada, extraction_method, ocr_used, metadata";
  let paginas: any[] = [];

  if (intent?.intent === "article_lookup" && intent.article) {
    // El valor viene de un modelo: solo se interpola un identificador simple.
    const article = intent.article.toLowerCase().replace(/[^0-9a-z]/g, "").slice(0, 12);
    if (article) {
      // Los vecinos permiten traer una ventana para recuperación contextual;
      // la decisión final se toma localmente y exige la secuencia N-1/N+1.
      const headings = articleSearchIdentifiers(article).flatMap((identifier) => [
        `%artículo ${identifier}%`,
        `%articulo ${identifier}%`,
        `%art1culo ${identifier}%`,
        `%artlculo ${identifier}%`,
      ]);
      const { data: matches, error: matchError } = await supabase
        .from("digemid_norma_paginas")
        .select(pageColumns)
        .eq("norma_id", norma.id)
        .or(
          headings.flatMap((heading) => [
            `text_normalized.ilike.${heading}`,
            `text_raw.ilike.${heading}`,
          ]).join(","),
        )
        .order("page_number")
        .limit(12);

      if (matchError) throw matchError;

      for (const match of matches ?? []) {
        const windowLimit = MAX_ARTICLE_EVIDENCE_PAGES + 3;
        let windowQuery = supabase
          .from("digemid_norma_paginas")
          .select(pageColumns)
          .eq("norma_id", norma.id)
          .gte("page_number", match.page_number)
          .order("page_number")
          .limit(windowLimit);

        if (match.source_asset_id != null) {
          windowQuery = windowQuery.eq("source_asset_id", match.source_asset_id);
        }
        const { data, error } = await windowQuery;

        if (error) throw error;
        const selection = selectArticleEvidence(
          data ?? [],
          article,
          MAX_ARTICLE_EVIDENCE_PAGES,
          (data?.length ?? 0) === windowLimit,
        );
        if (selection.status === "found") {
          paginas = selection.pages.map((p) => ({ ...p, articulo_solicitado: article }));
          break;
        }
        // Si una coincidencia estructural válida supera el máximo, no probar
        // otra repetición posterior del mismo encabezado y entregar solo la cola.
        if (selection.status === "limit_exceeded") break;
      }
    }
  } else {
    const { data, error } = await supabase
      .from("digemid_norma_paginas")
      .select(pageColumns)
      .eq("norma_id", norma.id)
      .order("page_number")
      .limit(MAX_PAGINAS_NORMA_PUNTUAL);

    if (error) throw error;
    paginas = data ?? [];
  }

  let relaciones: any[] = [];
  if (intent?.intent !== "article_lookup") {
    const { data, error } = await supabase
      .from("digemid_norma_relaciones")
      .select(
        "tipo_relacion, tipo_norma_afectada, numero_afectada, anio_afectada, descripcion_afectada, articulos_afectados, estado, norma_origen_id, norma_afectada_id, norma_origen_document_key, confidence_score, ai_reasoning",
      )
      .or(`norma_origen_id.eq.${norma.id},norma_afectada_id.eq.${norma.id}`);

    if (error) throw error;
    relaciones = data ?? [];
  }

  return { norma, paginas, relaciones };
}

function paginaComoChunk(pagina: any, norma: any) {
  return {
    document_key: norma.document_key,
    title: norma.titulo,
    published_date: norma.fecha_publicacion,
    page_number: pagina.page_number,
    text_content: textoDePagina(pagina),
    detail_url: norma.pdf_url ?? norma.source_url ?? "",
    quality_score: pagina.quality_score,
    revisado_manual: pagina.revisado_manual,
    extraction_method: pagina.extraction_method,
    ocr_used: pagina.ocr_used,
    source_asset_id: pagina.source_asset_id,
    article_match_method: pagina.article_match_method,
    articulo_solicitado: pagina.articulo_solicitado,
    has_tables: pagina.has_tables,
    tabla_verificada: pagina.tabla_verificada,
    metadata: pagina.metadata,
    posible_formula: pagina.posible_formula,
    estado_vigencia: norma.estado_vigencia,
    vigencia_norma_fuente: norma.vigencia_norma_fuente,
  };
}

/** Sufijo de confianza/razonamiento de la IA detectora (FASE 1) para una
 * relacion: ayuda al modelo de /consulta a ponderar cuanto pesa una
 * relacion AUN PENDIENTE de confirmacion humana (confianza baja + sin
 * razonamiento es mas facil de descartar que una con confianza alta y
 * razonamiento explicito citando el fragmento). Nunca se inventa un valor:
 * si no se guardo, se dice explicitamente que no hay dato. */
function sufijoConfianzaRelacion(r: any): string {
  const confianza = typeof r.confidence_score === "number"
    ? `${Math.round(r.confidence_score * 100)}%`
    : "no determinada";
  const razonamiento = (r.ai_reasoning ?? "").trim();
  return ` Confianza de la IA detectora: ${confianza}.` +
    (razonamiento ? ` Razonamiento: ${razonamiento}` : " Sin razonamiento registrado.");
}

/** Convierte las relaciones normativas en un bloque de texto adicional para
 * el modelo: deroga/modifica/prorroga detectados automaticamente, en las dos
 * direcciones. Nunca se presenta como confirmado por un humano — eso lo dice
 * `estado`. Incluye confidence_score/ai_reasoning (FASE 1) para que el
 * modelo pueda ponderar una relacion pendiente en vez de tratarla igual que
 * una ya confirmada por un humano. */
function formatRelacionesComoContexto(todas: any[], norma: any): string {
  // Una relacion rechazada por una persona es un dato falso: no va al modelo.
  const relaciones = todas.filter((r) => r.estado !== "rechazada");
  if (!relaciones.length) return "";

  const lineas = [
    "",
    `[Relaciones normativas de ${norma.document_key} detectadas automaticamente, estado de verificacion segun cada una]`,
  ];

  for (const r of relaciones) {
    if (r.norma_origen_id === norma.id) {
      lineas.push(
        `- ${norma.document_key} ${r.tipo_relacion} a ${r.tipo_norma_afectada ?? "norma"} ` +
          `${r.numero_afectada ?? "?"}-${r.anio_afectada ?? "?"} (${r.descripcion_afectada ?? "sin descripción"}). ` +
          `Estado: ${r.estado}.` + sufijoConfianzaRelacion(r),
      );
    } else {
      lineas.push(
        `- ${norma.document_key} fue afectada (${r.tipo_relacion}) por ${r.norma_origen_document_key ?? "otra norma"}. ` +
          `Estado: ${r.estado}.` + sufijoConfianzaRelacion(r),
      );
    }
  }

  return lineas.join("\n");
}

/** Banner de marca para los reportes HTML especiales: un shield inline en
 * SVG (sin depender de un archivo de logo que todavia no existe en el
 * repo) para que el reporte no se vea generico. Si el usuario manda su
 * logo real, esto se reemplaza por un <img> con ese archivo embebido. */
const BANNER_MARCA_HTML = `
  <div class="marca">
    <svg width="40" height="40" viewBox="0 0 24 24" fill="none" xmlns="http://www.w3.org/2000/svg">
      <path d="M12 2L4 5v6c0 5 3.5 8.5 8 11 4.5-2.5 8-6 8-11V5l-8-3z" fill="#2563eb"/>
      <path d="M9 12.5l2 2 4-4.5" stroke="#fff" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round" fill="none"/>
    </svg>
    <span>RegAlert · Alertas DIGEMID Perú</span>
  </div>`;

/** Reporte especial en HTML de una norma puntual: mismo contenido real que
 * se usa para responder (texto extraido pagina por pagina, con tablas
 * reconstruidas via renderTextoConTablasHtml), mas la interpretacion que
 * dio el modelo y las relaciones normativas conocidas — para que el
 * usuario pueda revisar con calma que pagina/articulo sustenta cada punto,
 * en vez de solo leer la respuesta corta del chat. */
function construirReporteEspecialNorma(
  norma: any,
  paginas: any[],
  relaciones: any[],
  interpretacion: string,
): string {
  const articulo: string | null = paginas[0]?.articulo_solicitado ?? null;
  const nombre = nombreNorma(norma.document_key);
  const titulo = articulo ? `${nombre} · Artículo ${articulo}` : nombre;
  const { texto: respuesta, avisos: avisosModelo } = separarCuerpo(interpretacion);
  const avisos = avisosParaPersona(
    evaluarConfianza(paginas.map((p: any) => paginaComoChunk(p, norma))),
    avisosModelo,
    respuesta.startsWith("⛔"),
  );

  const filasPaginas = paginas
    .map((p: any) => {
      const original = textoDePagina(p);
      const ocr = esOcrSinRevisar(p);
      // Unir lineas arruinaria una tabla aplanada o una formula: ahi se deja
      // la transcripcion tal como esta.
      const sinTocar = p.has_tables === true || p.posible_formula === true;
      const texto = renderTextoConTablasHtml(
        original,
        sinTocar ? undefined : (t) =>
          parrafosLegibles(t, {
            ocr,
            articulo,
            numeroRecuperado: p.article_match_method === "ocr_contextual_recovery",
          }).map((parrafo) => {
            if (parrafo.tipo === "titulo") return `<h4>${escapeHtml(parrafo.texto)}</h4>`;
            const html = escapeHtml(parrafo.texto)
              .replace(/^(Art[íi]culo\s+\d+[°º]?(?:-[A-Z])?\s*\.?\s*-?)/, "<b>$1</b>");
            return `<p>${html}</p>`;
          }).join("\n"),
      );
      const notas = [
        p.has_tables === true ? "contiene una tabla y sus columnas pueden verse desordenadas" : "",
        p.posible_formula === true ? "puede contener una fórmula que no se lee completa" : "",
      ].filter(Boolean);
      return `
        <section class="pagina">
          <h3>Página ${p.page_number}</h3>
          ${notas.length ? `<div class="aviso">Esta página ${notas.join(" y ")}.</div>` : ""}
          <div class="norma">${texto}</div>
          ${ocr && !sinTocar ? `<details><summary>Ver la transcripción original</summary><pre>${escapeHtml(original)}</pre></details>` : ""}
        </section>`;
    })
    .join("\n");

  const itemsRelaciones = lineasRelaciones(relaciones, norma).map((l) =>
    `<li>${escapeHtml(l).replace(/&lt;(\/?[bi])&gt;/g, "<$1>")}.</li>`
  );
  const seccionRelaciones = itemsRelaciones.length
    ? `
  <section class="bloque">
    <h2>📚 Normas relacionadas</h2>
    <ul class="relaciones">${itemsRelaciones.join("\n")}</ul>
  </section>`
    : "";
  const seccionAvisos = avisos.length
    ? `
  <section class="bloque avisos">
    <h2>⚠️ Ten en cuenta</h2>
    <ul>${avisos.map((a) => `<li>${formatConsultaAnswer(a)}</li>`).join("\n")}</ul>
  </section>`
    : "";
  const pdf = /^https?:\/\//.test(norma.pdf_url ?? norma.source_url ?? "") ? norma.pdf_url ?? norma.source_url : "";

  return `<!doctype html>
<html lang="es">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(titulo)}</title>
<style>
  body { font-family: system-ui, sans-serif; margin: 0; color: #1a1a1a; background: #f7f8fa; }
  .marca { display: flex; align-items: center; gap: 0.6rem; padding: 1rem 2rem; background: #0f172a; color: #fff; font-weight: 600; }
  .marca span { font-size: 1.05rem; }
  main { max-width: 860px; margin: 0 auto; padding: 1.5rem 2rem 3rem; }
  .encabezado { background: #fff; border-radius: 10px; padding: 1.25rem 1.5rem; box-shadow: 0 1px 3px rgba(0,0,0,0.08); margin-bottom: 1.5rem; }
  .encabezado h1 { font-size: 1.3rem; margin: 0 0 0.3rem; }
  .encabezado .meta { color: #555; font-size: 0.9rem; }
  .estado { display: inline-block; padding: 0.15rem 0.6rem; border-radius: 999px; font-size: 0.8rem; font-weight: 600; margin-top: 0.5rem; }
  .estado.vigente { background: #dcfce7; color: #166534; }
  .estado.otro { background: #fee2e2; color: #991b1b; }
  section.bloque { background: #fff; border-radius: 10px; padding: 1.25rem 1.5rem; box-shadow: 0 1px 3px rgba(0,0,0,0.08); margin-bottom: 1.5rem; }
  section.bloque h2 { font-size: 1.05rem; margin-top: 0; }
  .interpretacion { white-space: pre-wrap; line-height: 1.5; }
  .pagina { border-top: 1px solid #eee; padding-top: 1rem; margin-top: 1rem; }
  .pagina:first-child { border-top: none; padding-top: 0; margin-top: 0; }
  .pagina h3 { font-size: 0.95rem; color: #333; margin: 0 0 0.5rem; }
  .aviso { background: #fff8e1; border: 1px solid #ffe082; padding: 0.5rem 0.75rem; border-radius: 6px; font-size: 0.85rem; margin-bottom: 0.5rem; }
  pre { white-space: pre-wrap; word-break: break-word; font-size: 0.85rem; background: #fafafa; padding: 0.75rem; border-radius: 6px; }
  ul.relaciones { padding-left: 1.2rem; font-size: 0.92rem; line-height: 1.6; }
  table.tabla-extraida { border-collapse: collapse; width: auto; margin: 0.5rem 0; }
  table.tabla-extraida th, table.tabla-extraida td { border: 1px solid #999; padding: 0.35rem 0.6rem; font-size: 0.8rem; max-width: 420px; word-break: break-word; }
  table.tabla-extraida th { background: #eef2ff; }
  .avisos { border-left: 4px solid #f59e0b; }
  .avisos ul { margin: 0; padding-left: 1.2rem; line-height: 1.6; font-size: 0.92rem; }
  .norma p { line-height: 1.65; margin: 0 0 0.8rem; }
  .norma h4 { font-size: 0.9rem; margin: 1.2rem 0 0.6rem; text-align: center; }
  details { margin-top: 0.75rem; font-size: 0.85rem; color: #555; }
  summary { cursor: pointer; }
  a.pdf { display: inline-block; margin: 0.6rem 0 0 0.6rem; font-size: 0.85rem; color: #1d4ed8; }
  @media (max-width: 600px) { main { padding: 1rem 0.75rem 2rem; } .marca { padding: 0.8rem 1rem; } .encabezado, section.bloque { padding: 1rem; } }
  footer { text-align: center; color: #666; font-size: 0.8rem; padding: 1rem; }
</style>
</head>
<body>
${BANNER_MARCA_HTML}
<main>
  <div class="encabezado">
    <h1>${escapeHtml(titulo)}</h1>
    <div class="meta">${escapeHtml(norma.titulo ?? "")}</div>
    <div class="meta">Publicada: ${escapeHtml(norma.fecha_publicacion ? formatearFecha(norma.fecha_publicacion) : "sin fecha")}</div>
    <span class="estado ${norma.estado_vigencia === "vigente" ? "vigente" : "otro"}">
      ${escapeHtml(etiquetaVigencia(norma.estado_vigencia))}
    </span>
    ${pdf ? `<a class="pdf" href="${escapeHtml(pdf).replaceAll('"', "&quot;")}">Abrir el PDF oficial</a>` : ""}
  </div>

  <section class="bloque">
    <h2>🤖 Respuesta</h2>
    <div class="interpretacion">${formatConsultaAnswer(nombrarNormas(respuesta))}</div>
  </section>
${seccionAvisos}

  <section class="bloque">
    <h2>📄 ${articulo ? `Texto del artículo ${escapeHtml(articulo)}` : "Texto de la norma"}</h2>
    ${filasPaginas}
  </section>
${seccionRelaciones}
</main>
<footer>
  Generado automáticamente por RegAlert a partir de la extracción documental de DIGEMID.
  No reemplaza al Director Técnico ni a la autoridad sanitaria.
</footer>
</body>
</html>`;
}

/** Implementacion real de getRelacionesTematicas (consulta_runtime.ts):
 * relaciones normativas para la ruta tematica/generica de /consulta, donde
 * NO hay una sola norma de identidad exacta sino varios document_key
 * distintos entre los chunks ya permitidos por el gate de seguridad. Antes
 * de esto, esa ruta nunca consultaba digemid_norma_relaciones: una norma
 * derogada/modificada podia citarse ahi sin que el modelo (ni el usuario)
 * se enterara -el mismo riesgo que ya se habia cerrado para la ruta de
 * identidad exacta en getNormaConContenido. */
async function getRelacionesTematicas(
  documentKeys: string[],
): Promise<{ norma: any; relaciones: any[] }[]> {
  if (!documentKeys.length) return [];

  const { data: normas, error: errorNormas } = await supabase
    .from("digemid_normas")
    .select("id, document_key")
    .in("document_key", documentKeys);

  if (errorNormas) throw errorNormas;
  if (!normas?.length) return [];

  const ids = normas.map((n) => n.id);
  const filtros = ids
    .flatMap((id) => [`norma_origen_id.eq.${id}`, `norma_afectada_id.eq.${id}`])
    .join(",");
  const { data: relaciones, error: errorRelaciones } = await supabase
    .from("digemid_norma_relaciones")
    .select(
      "tipo_relacion, tipo_norma_afectada, numero_afectada, anio_afectada, descripcion_afectada, articulos_afectados, estado, norma_origen_id, norma_afectada_id, norma_origen_document_key, confidence_score, ai_reasoning",
    )
    .or(filtros);

  if (errorRelaciones) throw errorRelaciones;
  if (!relaciones?.length) return [];

  return normas
    .map((norma) => ({
      norma,
      relaciones: relaciones.filter(
        (r) => r.norma_origen_id === norma.id || r.norma_afectada_id === norma.id,
      ),
    }))
    .filter((entry) => entry.relaciones.length > 0);
}

/** Ambas rutas de /consulta comparten el gate antes de cualquier proveedor. */
async function answerConsulta(question: string) {
  return await answerConsultaRuntime(question, {
    interpretIntent: (question) => interpretConsultaIntent(question, {
      deepseekApiKey: DEEPSEEK_API_KEY,
      geminiApiKey: GEMINI_API_KEY,
      geminiModel: GEMINI_MODEL,
    }),
    searchChunks: searchConsultaChunks,
    suggestSimilarAlerts,
    resolverNormaPuntual: (question) => resolverNormaPuntual(supabase, question),
    getNormaConContenido,
    paginaComoChunk,
    buildContext: buildConsultaContext,
    sources: consultaSources,
    formatRelacionesComoContexto,
    formatRelacionesParaUsuario: relacionesParaMensaje,
    getRelacionesTematicas,
    construirReporte: construirReporteEspecialNorma,
    deepseek: DEEPSEEK_API_KEY || IA_CONSULTA ? responderConsulta : undefined,
    gemini: GEMINI_API_KEY ? callGemini : undefined,
  });
}

async function enviarMiPerfil(chatId: string): Promise<void> {
  const { data: usuario, error: usuarioError } = await supabase
    .from("digemid_bot_usuarios")
    .select("nombre, nombre_confirmado, prueba_estado, prueba_alertas_enviadas, prueba_inicio, plan_interes")
    .eq("telegram_chat_id", chatId)
    .maybeSingle();

  if (usuarioError || !usuario) {
    return await sendMessage(chatId, "⚠️ No pude encontrar tu perfil. Escribe /start primero.");
  }

  const { data: suscripcion } = await supabase
    .from("digemid_suscripciones")
    .select("nivel, estado, fecha_fin")
    .eq("telegram_chat_id", chatId)
    .eq("estado", "activo")
    .maybeSingle();

  const lines = [
    "🪪 <b>Tu perfil</b>",
    "",
    `Nombre registrado: <b>${escapeHtml(usuario.nombre ?? "sin registrar")}</b>` +
      (usuario.nombre_confirmado ? "" : " (por defecto — usa /registrarme para elegir el tuyo)"),
  ];

  if (suscripcion && !suscripcionVigente(suscripcion, getLimaDateParts().isoDate)) {
    lines.push(
      `Tu plan <b>${escapeHtml(NOMBRES_PLAN[suscripcion.nivel] ?? suscripcion.nivel)}</b> venció el ${escapeHtml(suscripcion.fecha_fin ?? "")}. ` +
        `Para renovarlo escribe <code>/suscribirme ${escapeHtml(suscripcion.nivel)}</code>.`,
    );
  } else if (suscripcion) {
    lines.push(`Plan activo: <b>${escapeHtml(NOMBRES_PLAN[suscripcion.nivel] ?? suscripcion.nivel)}</b> hasta ${escapeHtml(suscripcion.fecha_fin ?? "sin fecha")}.`);
  } else if (usuario.prueba_estado === "activa") {
    lines.push(`Prueba de IA activa (${PRUEBA_IA_CONSULTAS_DIA} consultas al día durante ${PRUEBA_IA_DIAS} días). Tus alertas son gratis.`);
  } else if (usuario.prueba_estado === "finalizada") {
    lines.push("Tu prueba de IA ya terminó. Tus alertas siguen llegando gratis. Escribe /suscribirme para ver los planes de IA.");
  } else {
    lines.push(`Tus alertas de DIGEMID y la normativa nueva son gratis. Escribe /suscribirme para probar la IA: ${PRUEBA_IA_CONSULTAS_DIA} consultas al día durante ${PRUEBA_IA_DIAS} días.`);
  }

  return await sendMessage(chatId, lines.join("\n"));
}

async function solicitarPlan(
  chatId: string,
  userId: string | undefined,
  nivelSolicitado: string,
): Promise<void> {
  await logConsulta({ chatId, userId, command: "/suscribirme", queryText: nivelSolicitado, status: "ok" });

  await supabase
    .from("digemid_bot_usuarios")
    .update({ pago_pendiente_nivel: nivelSolicitado })
    .eq("telegram_chat_id", chatId);

  const precio = NIVEL_PRECIOS[nivelSolicitado];

  if (!YAPE_NUMERO) {
    // Admin aun no configuro el Yape receptor: avisamos y caemos al flujo manual anterior.
    const admins = ADMIN_CHAT_IDS
      .split(",")
      .map((item: string) => item.trim())
      .filter((item: string) => item.length > 0);

    for (const adminId of admins) {
      await sendMessage(
        adminId,
        `⚠️ Falta configurar YAPE_NUMERO. Solicitud pendiente de <code>${escapeHtml(chatId)}</code> para plan <b>${escapeHtml(nivelSolicitado)}</b>. Usa <code>/activar ${escapeHtml(chatId)} ${escapeHtml(nivelSolicitado)} 30</code> para activarlo manualmente.`,
      );
    }

    return await sendMessage(
      chatId,
      `✅ Solicitud registrada. En breve te contactamos para coordinar el pago y activar tu plan <b>${escapeHtml(nivelSolicitado)}</b> (S/${precio}/mes).`,
    );
  }

  await sendMessage(
    chatId,
    `💳 Para activar el plan <b>${escapeHtml(nivelSolicitado)}</b> (S/${precio}/mes):\n\n` +
      `1️⃣ Yapea <b>S/${precio}</b> a este número: <b>${escapeHtml(YAPE_NUMERO)}</b>${YAPE_TITULAR ? ` (${escapeHtml(YAPE_TITULAR)})` : ""}\n` +
      `2️⃣ Escribe aquí <code>/pague</code> seguido del número de operación. Ejemplo: <code>/pague 000123456</code>\n\n` +
      `El número de operación te lo muestra Yape al confirmar el pago. En cuanto lo verifiquemos, activamos tu plan.`,
  );
}

/** Consultas extra para quien ya tiene un plan pagado vigente. */
async function solicitarRecarga(chatId: string, userId: string | undefined): Promise<void> {
  const { nivelPagado } = await getEstadoAcceso(chatId);

  if (!nivelPagado) {
    return await sendMessage(
      chatId,
      `Las recargas son para quienes tienen un plan activo. Elige el tuyo:\n\n${PLANES_TEXTO_CORTO}`,
      planesKeyboard(),
    );
  }

  await logConsulta({ chatId, userId, command: "/recargar", status: "ok" });

  const { error } = await supabase
    .from("digemid_bot_usuarios")
    .update({ pago_pendiente_nivel: conceptoRecarga(RECARGA_CONSULTAS) })
    .eq("telegram_chat_id", chatId);

  if (error) {
    return await sendMessage(chatId, "⚠️ No pude preparar el pago. Intenta de nuevo en unos minutos.");
  }

  if (!YAPE_NUMERO) {
    await avisarAdmins(
      `⚠️ Falta configurar YAPE_NUMERO. <code>${escapeHtml(chatId)}</code> quiere una recarga de S/${RECARGA_PRECIO}.`,
    );
    return await sendMessage(chatId, "✅ Solicitud registrada. En breve te contactamos para coordinar el pago.");
  }

  return await sendMessage(
    chatId,
    `➕ <b>Recarga de ${RECARGA_CONSULTAS} consultas — S/${RECARGA_PRECIO}</b>\n\n` +
      `1️⃣ Yapea <b>S/${RECARGA_PRECIO}</b> a este número: <b>${escapeHtml(YAPE_NUMERO)}</b>${YAPE_TITULAR ? ` (${escapeHtml(YAPE_TITULAR)})` : ""}\n` +
      "2️⃣ Escribe aquí <code>/pague</code> seguido del número de operación. Ejemplo: <code>/pague 000123456</code>\n\n" +
      "Se usan solo cuando se te acaba el cupo de tu plan, y no vencen mientras tu plan siga activo.",
  );
}

/** El cliente acepto el precio de la revision con IA: se le pide el Yape. La
 * revision NO empieza aqui, sino cuando un administrador confirma el pago
 * (ver confirmarPagoPoes). */
async function solicitarPagoPoes(chatId: string, poesId: string): Promise<Response> {
  const { data: poes, error } = await supabase
    .from("digemid_poes")
    .select("cotizacion, procedimientos_meta")
    .eq("id", poesId)
    .eq("chat_id", chatId)
    .eq("estado", "cotizado")
    .maybeSingle();

  const precio = Number(poes?.cotizacion?.precio_pen);

  if (error || !(precio > 0)) {
    return await sendMessage(
      chatId,
      "⚠️ No pude procesar esa acción (puede que ya se haya resuelto antes). Escribe /poes para subir uno nuevo.",
    );
  }

  // Análisis antiguos sin procedimientos: la revisión no tendría qué leer, así que no se cobra.
  if (!poes?.procedimientos_meta?.length) {
    return await sendMessage(
      chatId,
      "⚠️ En ese análisis no reconocimos los procedimientos de tu manual, así que no te cobraremos la revisión.\n\n" +
        "Envía el PDF otra vez con /poes. El análisis inicial es gratis y ahora lee más formatos.",
    );
  }

  const { data: reportados } = await supabase
    .from("digemid_pagos_yape")
    .select("id")
    .eq("chat_id", chatId)
    .eq("nivel", conceptoPoes(poesId))
    .eq("estado", "pendiente")
    .limit(1);

  if (reportados?.length) {
    return await sendMessage(chatId, "⏳ Ya recibimos tu pago de esta revisión. Empieza en cuanto lo verifiquemos; no pagues de nuevo.");
  }

  const { error: pendienteError } = await supabase
    .from("digemid_bot_usuarios")
    .update({ pago_pendiente_nivel: conceptoPoes(poesId) })
    .eq("telegram_chat_id", chatId);

  if (pendienteError) {
    return await sendMessage(chatId, "⚠️ No pude preparar el pago. Intenta de nuevo en unos minutos.");
  }

  if (!YAPE_NUMERO) {
    await avisarAdmins(
      `⚠️ Falta configurar YAPE_NUMERO. <code>${escapeHtml(chatId)}</code> quiere pagar S/${precio.toFixed(2)} por la revisión de un POES.`,
    );
    return await sendMessage(chatId, "✅ Solicitud registrada. En breve te contactamos para coordinar el pago.");
  }

  return await sendMessage(
    chatId,
    `💳 <b>Revisión de tu POES con IA — S/${precio.toFixed(2)}</b>\n\n` +
      `1️⃣ Yapea <b>S/${precio.toFixed(2)}</b> a este número: <b>${escapeHtml(YAPE_NUMERO)}</b>${YAPE_TITULAR ? ` (${escapeHtml(YAPE_TITULAR)})` : ""}\n` +
      "2️⃣ Escribe aquí <code>/pague</code> seguido del número de operación. Ejemplo: <code>/pague 000123456</code>\n\n" +
      "La revisión empieza cuando verifiquemos el pago.",
  );
}

/** Que se esta pagando y cuanto: un plan mensual, una recarga o la revision de un POES.
 * null si no hay nada pendiente o ese POES ya no se puede pagar. */
async function detallePagoPendiente(
  chatId: string,
  concepto: string | null | undefined,
): Promise<{ monto: number; descripcion: string } | null> {
  if (!concepto) return null;

  const recarga = consultasDeRecarga(concepto);
  if (recarga) {
    return { monto: RECARGA_PRECIO, descripcion: `Recarga: <b>${recarga} consultas</b> (S/${RECARGA_PRECIO}, pago único)` };
  }

  const poesId = poesIdDeConcepto(concepto);
  if (!poesId) {
    const precio = NIVEL_PRECIOS[concepto];
    return precio ? { monto: precio, descripcion: `Plan: <b>${escapeHtml(concepto)}</b> (S/${precio}/mes)` } : null;
  }

  const { data: poes } = await supabase
    .from("digemid_poes")
    .select("file_name, cotizacion")
    .eq("id", poesId)
    .eq("chat_id", chatId)
    .eq("estado", "cotizado")
    .maybeSingle();

  const precio = Number(poes?.cotizacion?.precio_pen);
  if (!poes || !(precio > 0)) return null;
  return {
    monto: precio,
    descripcion: descripcionPoes(poes.file_name, precio),
  };
}

/** Pago de un POES verificado: recien aqui se encola la revision con IA. Acepta
 * tambien "cancelado" porque el cliente pudo tocar Cancelar despues de pagar. */
async function confirmarPagoPoes(chatId: string, poesId: string): Promise<{ message: string } | null> {
  const { data: filas, error } = await supabase
    .from("digemid_poes")
    .update({ estado: "confirmado_ia", updated_at: new Date().toISOString() })
    .eq("id", poesId)
    .eq("chat_id", chatId)
    .in("estado", ["cotizado", "cancelado"])
    .select("id");

  if (error) return error;
  if (!filas?.length) {
    return { message: "ese POES ya fue pagado o no existe. Si es un pago doble, recházalo y devuelve el dinero." };
  }

  await dispararWorkflowPoes("digemid-poes-revisar-confirmados.yml");
  return null;
}

async function reportarPagoYape(
  chatId: string,
  userId: string | undefined,
  codigoOperacion: string,
): Promise<void> {
  const { data: usuario } = await supabase
    .from("digemid_bot_usuarios")
    .select("nombre, telefono, pago_pendiente_nivel")
    .eq("telegram_chat_id", chatId)
    .maybeSingle();

  const nivel = usuario?.pago_pendiente_nivel;
  const detalle = await detallePagoPendiente(chatId, nivel);

  if (!detalle) {
    return await sendMessage(
      chatId,
      "Primero elige un plan con <code>/suscribirme basico</code> (o consultoria/empresarial), o sube tu POES con /poes y acepta el precio. Luego reporta tu pago.",
    );
  }

  const { monto, descripcion } = detalle;
  const { data: pago, error } = await supabase
    .from("digemid_pagos_yape")
    .insert({
      chat_id: chatId,
      nivel,
      monto_esperado: monto,
      codigo_operacion: codigoOperacion,
    })
    .select("id")
    .single();

  if (error) {
    if (error.code === "23505") {
      // Codigo de operacion repetido: alguien ya lo registro antes (mismo usuario o
      // alguien que lo comparte). No se acepta un codigo dos veces.
      await avisarAdmins(avisoCodigoRepetido(chatId, codigoOperacion));

      return await sendMessage(
        chatId,
        `⚠️ Ese código de operación ya fue registrado antes. Si crees que es un error, ${textoSoporte()}.`,
      );
    }

    return await sendMessage(chatId, `⚠️ Error al reportar el pago: ${escapeHtml(error.message)}`);
  }

  const aviso = avisoDePago({ id: pago.id, chatId, codigo: codigoOperacion }, usuario, descripcion);
  await avisarAdmins(aviso.texto, aviso.teclado);

  await sendMessage(
    chatId,
    poesIdDeConcepto(nivel)
      ? "✅ Recibimos tu código de operación. En cuanto lo verifiquemos, empieza la revisión de tu POES."
      : consultasDeRecarga(nivel)
      ? "✅ Recibimos tu código de operación. En cuanto lo verifiquemos, sumamos tu recarga (normalmente en minutos)."
      : "✅ Recibimos tu código de operación. En cuanto lo verifiquemos, activamos tu plan (normalmente en minutos).",
  );
}

function textoSoporte(): string {
  return SOPORTE_CONTACTO ? `escríbenos a ${escapeHtml(SOPORTE_CONTACTO)}` : "contáctanos";
}

/** Durante la prueba, la web solo se ofrece a los administradores. */
function webDisponible(chatId: string): boolean {
  return !WEB_EN_PRUEBA || isAdmin(chatId);
}

/** Entrega el código de un solo uso para entrar a la web. Pedir otro anula el anterior.
 * poesId: documento que se abre al entrar, si el codigo se pidio desde su mensaje. */
async function enviarCodigoWeb(chatId: string, userId: string | undefined, chatType: string, poesId = "") {
  if (chatType !== "private") {
    return await sendMessage(chatId, "🔐 El código para entrar a la web solo se entrega en el chat privado con el bot.");
  }
  if (!webDisponible(chatId)) {
    return await sendMessage(
      chatId,
      "🌐 La página web está en prueba y pronto se abrirá para todos. Mientras tanto, aquí tienes todo lo de siempre.",
      mainMenu(),
    );
  }

  const codigo = generarCodigoWeb();
  const { error } = await supabase.from("digemid_web_codigos").upsert({
    telegram_chat_id: chatId,
    codigo_hash: await huellaCodigoWeb(codigo),
    expira_en: new Date(Date.now() + MINUTOS_CODIGO_WEB * 60_000).toISOString(),
    creado_en: new Date().toISOString(),
  });
  if (error) {
    console.error("CODIGO_WEB_ERROR:", error.message);
    return await sendMessage(chatId, "⚠️ No pude crear tu código. Intenta de nuevo en un momento.");
  }

  await logConsulta({ chatId, userId, command: "/web", status: "ok" });
  return await sendMessage(
    chatId,
    `🔐 <b>Tu código para entrar a la web</b>\n\n<code>${mostrarCodigoWeb(codigo)}</code>\n\n` +
      `Escríbelo en la página o toca el botón. Vence en ${MINUTOS_CODIGO_WEB} minutos y sirve una sola vez.\n\n` +
      "⚠️ No lo compartas: quien lo tenga puede ver tus documentos.",
    // Va después de # para que el código no viaje al servidor de la página.
    { inline_keyboard: [[{ text: "🌐 Entrar a la web", url: `${ORIGENES_WEB[0]}/#entrar?codigo=${codigo}${poesId && `&poes=${poesId}`}` }]] },
  );
}

/** Avisa a los administradores sin interrumpir el flujo del cliente si alguno
 * bloqueo el bot o Telegram falla: el pago ya quedo registrado. */
async function avisarAdmins(texto: string, teclado?: Record<string, unknown>): Promise<void> {
  const admins = ADMIN_CHAT_IDS
    .split(",")
    .map((item: string) => item.trim())
    .filter((item: string) => item.length > 0);

  for (const adminId of admins) {
    try {
      await sendMessage(adminId, texto, teclado);
    } catch (error) {
      console.error("AVISO_ADMIN_ERROR:", error);
    }
  }
}

/** Activa o renueva el plan de un pago confirmado (ver calcularFechaFinPago). */
async function activarPlanPagado(
  targetChatId: string,
  nivel: string,
): Promise<{ fechaFin: string; error: { message: string } | null }> {
  const { data: actual, error } = await supabase
    .from("digemid_suscripciones")
    .select("nivel, estado, fecha_fin")
    .eq("telegram_chat_id", targetChatId)
    .maybeSingle();

  if (error) return { fechaFin: "", error };

  const { isoDate } = getLimaDateParts();
  const fechaFin = calcularFechaFinPago(actual, nivel, isoDate, DIAS_PLAN);
  return await guardarSuscripcion(targetChatId, nivel, fechaFin, "yape");
}

async function activarSuscripcion(
  targetChatId: string,
  nivel: string,
  dias: number,
  metodoPago?: string,
): Promise<{ fechaFin: string; error: { message: string } | null }> {
  const { isoDate } = getLimaDateParts();
  return await guardarSuscripcion(targetChatId, nivel, shiftIsoDate(isoDate, dias), metodoPago);
}

async function guardarSuscripcion(
  targetChatId: string,
  nivel: string,
  fechaFin: string,
  metodoPago?: string,
): Promise<{ fechaFin: string; error: { message: string } | null }> {
  const { isoDate } = getLimaDateParts();
  const { error } = await supabase.from("digemid_suscripciones").upsert(
    {
      telegram_chat_id: targetChatId,
      nivel,
      estado: "activo",
      fecha_inicio: isoDate,
      fecha_fin: fechaFin,
      metodo_pago: metodoPago ?? null,
    },
    { onConflict: "telegram_chat_id" },
  );

  return { fechaFin, error };
}

async function getAlertDetail(alertNumber: string) {
  const cleanNumber = alertNumber.trim();

  const { data, error } = await supabase
    .from("digemid_alertas_v")
    .select(ALERT_SELECT)
    .eq("alert_number", cleanNumber)
    .limit(1)
    .maybeSingle();

  if (error) throw error;

  return data;
}


function extraerPdfPublicoNorma(raw: any): string | null {
  const candidatos: unknown[] = [
    raw?.source_pdf,
    raw?.official_pdf_url,
    raw?.pdf_url,
  ];

  const correcciones = raw?.metadata_corrections;
  if (correcciones && typeof correcciones === "object") {
    for (const value of Object.values(correcciones)) {
      if (!value || typeof value !== "object") continue;
      const item = value as Record<string, unknown>;
      candidatos.push(item.source_pdf, item.official_pdf_url, item.pdf_url);
    }
  }

  for (const candidato of candidatos) {
    if (typeof candidato !== "string" || !/^https?:\/\//i.test(candidato)) continue;
    // Las URLs firmadas de nuestro Storage caducan; no se usan como enlace
    // permanente de la ficha /norma.
    if (parseSupabaseStorageObjectUrl(candidato, SUPABASE_URL)) continue;
    return candidato;
  }

  return null;
}

async function getNormaDetail(documentKey: string) {
  const key = documentKey.trim().toUpperCase();

  const { data: norma, error } = await supabase
    .from("digemid_normas")
    .select("id, document_key, titulo, tipo_norma, numero, anio, fecha_publicacion, fecha_promulgacion, entidad_emisora, fuente_oficial, source_url, pdf_url, drive_file_url, file_storage_path, process_status, estado_vigencia, raw")
    .eq("document_key", key)
    .maybeSingle();

  if (error) throw error;
  if (!norma) return null;

  const [{ data: paginas, error: pageError }, { data: relaciones, error: relationError }] =
    await Promise.all([
      supabase
        .from("digemid_norma_paginas")
        .select("page_number, quality_score, revisado_manual, has_tables, tabla_verificada, posible_formula, posible_grafico, es_formulario_anexo")
        .eq("norma_id", norma.id)
        .order("page_number"),
      supabase
        .from("digemid_norma_relaciones")
        .select("norma_origen_document_key, tipo_relacion, estado, effective_date")
        .eq("norma_afectada_id", norma.id)
        .eq("estado", "confirmada")
        .eq("tipo_relacion", "deroga")
        .order("resuelto_en", { ascending: false }),
    ]);

  if (pageError) throw pageError;
  if (relationError) throw relationError;

  const pages = (paginas ?? []) as RevisionPage[];
  const pendingPages = pages.filter((p) =>
    hasPendingRevision(p, UMBRAL_BAJA_CALIDAD_NORMA)
  );
  const summary = summarizeRevisionPages(
    pendingPages,
    UMBRAL_BAJA_CALIDAD_NORMA,
  );

  const derogadaPor = (relaciones ?? [])[0] ?? null;
  const publicPdfUrl = norma.drive_file_url || extraerPdfPublicoNorma(norma.raw);

  return {
    norma,
    totalPages: pages.length,
    reviewedPages: pages.filter((p) => p.revisado_manual === true).length,
    pendingPages: pendingPages.length,
    summary,
    derogadaPor,
    publicPdfUrl,
  };
}

function formatNormaDetail(detail: Awaited<ReturnType<typeof getNormaDetail>>): string {
  if (!detail) return "";

  const {
    norma,
    totalPages,
    reviewedPages,
    pendingPages,
    summary,
    derogadaPor,
  } = detail;
  const fecha = norma.fecha_publicacion ?? norma.fecha_promulgacion ?? "Sin fecha";
  const vigencia = norma.estado_vigencia ?? "sin_verificar";

  const lines = [
    `📚 <b>${escapeHtml(norma.document_key)}</b>`,
    escapeHtml(norma.titulo ?? "Sin título"),
    "",
    `📅 <b>Publicación:</b> ${escapeHtml(fecha)}`,
    `🏛️ <b>Entidad:</b> ${escapeHtml(norma.entidad_emisora ?? "No registrada")}`,
    `⚖️ <b>Vigencia:</b> ${escapeHtml(etiquetaVigencia(vigencia))}`,
  ];

  if (vigencia === "derogada" && derogadaPor?.norma_origen_document_key) {
    lines.push(
      `↳ Derogada por <b>${escapeHtml(derogadaPor.norma_origen_document_key)}</b>` +
        (derogadaPor.effective_date ? ` — ${escapeHtml(derogadaPor.effective_date)}` : ""),
    );
  }

  lines.push(
    "",
    "📋 <b>Documento</b>",
    `• PDF: ${detail.publicPdfUrl ? "✅ disponible" : norma.file_storage_path ? "📦 archivado" : "⚠️ no disponible"}`,
    `• Páginas: <b>${totalPages}</b>`,
    `• Revisadas: <b>${reviewedPages}</b>`,
    `• Pendientes: <b>${pendingPages}</b>`,
  );

  if (pendingPages > 0) {
    if (summary.texto) lines.push(`  📝 Texto/OCR: ${summary.texto}`);
    if (summary.tabla) lines.push(`  📊 Tablas: ${summary.tabla}`);
    if (summary.formula) lines.push(`  🧮 Fórmulas: ${summary.formula}`);
    if (summary.grafico) lines.push(`  🖼️ Gráficos: ${summary.grafico}`);
    if (summary.anexo) lines.push(`  📑 Anexos/formularios: ${summary.anexo}`);
  } else if (totalPages > 0) {
    lines.push("  ✅ Sin observaciones automáticas pendientes.");
  }

  lines.push(
    "",
    `💬 <code>/consulta [pregunta] ${escapeHtml(norma.document_key)}</code>`,
  );

  return lines.join("\n");
}

function normaDetailButtons(
  detail: NonNullable<Awaited<ReturnType<typeof getNormaDetail>>>,
  esAdmin: boolean,
) {
  const rows: any[][] = [];
  const { norma, pendingPages, publicPdfUrl } = detail;

  if (publicPdfUrl) {
    rows.push([{ text: "📄 Ver PDF", url: publicPdfUrl }]);
  }

  // Cuando existe una copia archivada en Drive, ese es el acceso operativo.
  // La URL oficial histórica se conserva en metadata para trazabilidad, pero
  // no se muestra como botón porque en normativa antigua puede estar rota.
  if (!norma.drive_file_url && norma.source_url) {
    rows.push([{ text: "🔗 Fuente oficial", url: norma.source_url }]);
  }

  if (esAdmin && pendingPages > 0) {
    rows.push([{ text: "🧪 Revisar pendientes", callback_data: `rev:n:${norma.id}` }]);
  }

  rows.push([{ text: "⬅️ Volver al menú", callback_data: "menu:principal" }]);
  return { inline_keyboard: rows };
}

async function handleCommand(
  chatId: string,
  userId: string | undefined,
  text: string,
  chatType: string,
  esUsuarioNuevo = false,
) {
  const trimmed = text.trim();

  const mappedCommand = KEYBOARD_LABEL_COMMANDS[trimmed];
  if (mappedCommand) {
    return await handleCommand(chatId, userId, mappedCommand, chatType, esUsuarioNuevo);
  }

  if (trimmed.startsWith("🤖 Consulta IA")) {
    return await handleCommand(chatId, userId, "/consulta", chatType, esUsuarioNuevo);
  }

  // Ver alertas y normativa (/ultimas, /hoy, /buscar, /detalle...) es gratis
  // para todos. Solo las consultas con IA, que le cuestan al servicio,
  // requieren prueba activa o plan.
  const requiereAcceso = trimmed.startsWith("/consulta");

  if (requiereAcceso && !isAdmin(chatId)) {
    const estado = await getEstadoAcceso(chatId);
    if (!tieneAccesoActivo(estado)) {
      return await sendMessage(chatId, ACCESO_REQUERIDO_TEXTO, trialKeyboard());
    }
  }

  // "/start web" llega desde el botón de la página.
  if (trimmed === "/web" || trimmed === "/start web") {
    return await enviarCodigoWeb(chatId, userId, chatType);
  }

  // Botones de la página: subir un manual o pagar la revisión de uno ya analizado.
  // Al administrador también se le pide el pago, para que pruebe lo mismo que un cliente.
  if (trimmed === "/start poes") {
    return await handleCommand(chatId, userId, "/poes", chatType, esUsuarioNuevo);
  }
  const poesPorPagar = trimmed.match(/^\/start poes_([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})$/i)?.[1];
  if (poesPorPagar) {
    return await solicitarPagoPoes(chatId, poesPorPagar.toLowerCase());
  }

  const esComandoStart = trimmed === "/start" || trimmed.startsWith("/start ");

  if (esComandoStart || trimmed === "/menu") {
    await logConsulta({
      chatId,
      userId,
      command: esComandoStart ? "/start" : "/menu",
      status: "ok",
    });

    if (esComandoStart) {
      const payload = trimmed.startsWith("/start ") ? trimmed.slice(7).trim() : "";

      await sendMessage(chatId, "👋 Bienvenido a RegAlert DIGEMID.", await persistentKeyboard(chatId));

      if (esUsuarioNuevo) {
        await sendMessage(
          chatId,
          "📝 Para identificarte en tus consultas de cuenta o membresía, cuéntanos con qué nombre quieres registrarte:\n" +
            "<code>/registrarme Tu Nombre Completo</code>\n\n" +
            "Ese será siempre el nombre con el que te reconocemos, aunque cambies tu nombre de Telegram. Puedes verlo cuando quieras con <code>/miperfil</code>.",
        );
      }

      if (payload.startsWith("plan_")) {
        // Deep-link desde la landing page: /start plan_basico, plan_consultoria, plan_prueba...
        const nivelSolicitado = payload.slice(5).toLowerCase();

        if (nivelSolicitado === "prueba") {
          await supabase
            .from("digemid_bot_usuarios")
            .update({ origen: "landing_page" })
            .eq("telegram_chat_id", chatId);

          await sendMessage(chatId, TRIAL_TEXTO, trialKeyboard());
          return;
        }

        if (nivelSolicitado in NIVEL_PRECIOS && nivelSolicitado !== "gratis") {
          await supabase
            .from("digemid_bot_usuarios")
            .update({ origen: "landing_page", plan_interes: nivelSolicitado })
            .eq("telegram_chat_id", chatId);

          await sendMessage(chatId, TRIAL_TEXTO, trialKeyboard(nivelSolicitado));
          return;
        }
      } else if (payload) {
        await consumirInvitacion(payload, chatId);
      } else {
        // /start sin ningun payload: entrada organica (alguien encontro el bot
        // directo en Telegram). Si todavia no eligio ni prueba ni plan, se le
        // ofrece lo mismo que a quien llega por la landing page.
        const estado = await getEstadoAcceso(chatId);

        if (!estado.legado && !estado.pruebaEstado && !estado.nivelPagado) {
          await supabase
            .from("digemid_bot_usuarios")
            .update({ origen: "organico" })
            .eq("telegram_chat_id", chatId);

          await sendMessage(chatId, TRIAL_TEXTO, trialKeyboard());
          return;
        }
      }
    }

    return await sendMessage(
      chatId,
      esComandoStart
        ? `${mainMenuText()}\n\n💡 <b>¿Primera vez?</b> Toca "Probar una consulta de ejemplo" y mira cómo respondo con la fuente oficial citada.`
        : mainMenuText(),
      mainMenu(esComandoStart),
    );
  }

  if (trimmed === "/comandos" || trimmed.startsWith("/comandos ")) {
    return await sendMessage(chatId, textoComandosWiki(isAdmin(chatId), trimmed.slice("/comandos".length)));
  }

  if (trimmed === "/ayuda") {
    await logConsulta({ chatId, userId, command: "/ayuda", status: "ok" });

    return await sendMessage(chatId, helpText(isAdmin(chatId)), mainMenu());
  }

  if (trimmed === "/guia") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    return await sendMessage(
      chatId,
      "📘 <b>Guía rápida RegAlert</b>\n\n" +
        "<b>Revisión documental:</b>\n" +
        "1. /revision\n" +
        "2. Elige la norma.\n" +
        "3. Elige Texto, Tabla, Fórmula, Gráfico o Anexo.\n" +
        "4. Elige una página.\n" +
        "5. Sube PDF + TXT a ChatGPT.\n" +
        "6. Reenvía solo el TXT corregido al bot.\n" +
        "7. Usa «➡️ Siguiente observación» hasta terminar.\n\n" +
        "<b>Consulta:</b> /norma, /consulta, /normaestado\n" +
        "<b>Alertas:</b> /ultimas, /hoy, /semana, /recientes, /mes, /buscar, /detalle\n\n" +
        "La wiki completa explica cada comando y qué hacer con tablas, fórmulas, gráficos y anexos.",
      {
        inline_keyboard: [[{
          text: "📖 Abrir wiki completa",
          url: "https://github.com/edwinvqm38-commits/regalert-digemid/blob/main/docs/GUIA_COMANDOS_TELEGRAM.md",
        }], [{ text: "🧪 Abrir revisión", callback_data: "rev:home" }]],
      },
    );
  }

  if (trimmed === "/alertas") {
    await logConsulta({ chatId, userId, command: "/alertas", status: "ok" });

    return await sendMessage(
      chatId,
      "🚨 <b>Alertas DIGEMID</b>\n\n¿Qué deseas consultar?",
      alertasMenu(),
    );
  }

  if (trimmed === "/ultimas") {
    const rows = await getLatestAlerts(5);
    await logConsulta({
      chatId,
      userId,
      command: "/ultimas",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatAlertList("🆕 <b>Últimas alertas DIGEMID</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (trimmed === "/normas") {
    const rows = await getLatestNormativa(8);
    await logConsulta({
      chatId,
      userId,
      command: "/normas",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatNormativaList("📜 <b>Últimas leyes, reglamentos y decretos</b>", rows),
      mainMenu(),
    );
    return;
  }

  if (trimmed === "/norma" || trimmed.startsWith("/norma ")) {
    const documentKey = trimmed.replace(/^\/norma\b/i, "").trim();

    if (!documentKey) {
      return await sendMessage(
        chatId,
        "📚 Escribe el código de la norma.\n\nEjemplo:\n<code>/norma RM-1753-2002</code>",
        mainMenu(),
      );
    }

    const detail = await getNormaDetail(documentKey);

    await logConsulta({
      chatId,
      userId,
      command: "/norma",
      queryText: documentKey,
      resultCount: detail ? 1 : 0,
      status: "ok",
    });

    if (!detail) {
      return await sendMessage(
        chatId,
        `📭 No encontré la norma <b>${escapeHtml(documentKey)}</b>.`,
        mainMenu(),
      );
    }

    return await sendMessage(
      chatId,
      formatNormaDetail(detail),
      normaDetailButtons(detail, isAdmin(chatId)),
    );
  }

  if (trimmed === "/hoy") {
    const rows = await getTodayAlerts();
    await logConsulta({
      chatId,
      userId,
      command: "/hoy",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatAlertList("📅 <b>Alertas DIGEMID de hoy</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (trimmed === "/semana") {
    const { rows, total } = await getAlertasSemana(10);
    await logConsulta({
      chatId,
      userId,
      command: "/semana",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatWeekAlertList(rows, total, 10),
      alertasMenu(),
    );
    return;
  }

  if (trimmed === "/recientes") {
    const rows = await getRecentAlerts(10);
    await logConsulta({
      chatId,
      userId,
      command: "/recientes",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatRecentAlertList(rows),
      alertasMenu(),
    );
    return;
  }

  if (trimmed === "/mes") {
    const rows = await getMonthAlerts();
    await logConsulta({
      chatId,
      userId,
      command: "/mes",
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatAlertList("🗓️ <b>Alertas DIGEMID del mes</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (trimmed.startsWith("/detalle")) {
    const number = trimmed.replace("/detalle", "").trim();

    if (!number) {
      return await sendMessage(
        chatId,
        "🔢 Escribe el número de alerta.\n\nEjemplo:\n<code>/detalle 50-2026</code>",
        alertasMenu(),
      );
    }

    const row = await getAlertDetail(number);

    await logConsulta({
      chatId,
      userId,
      command: "/detalle",
      queryText: number,
      resultCount: row ? 1 : 0,
      status: "ok",
    });

    if (!row) {
      return await sendMessage(
        chatId,
        `📭 No encontré la alerta <b>${escapeHtml(number)}</b>.`,
        alertasMenu(),
      );
    }

    await sendMessage(chatId, formatAlertDetail(row), detailButtons(row));
    return;
  }

  if (trimmed.startsWith("/buscar")) {
    const query = trimmed.replace("/buscar", "").trim();

    if (!query) {
      return await sendMessage(
        chatId,
        "🔎 Escribe una palabra para buscar.\n\nEjemplo:\n<code>/buscar retiro</code>",
        alertasMenu(),
      );
    }

    const rows = await searchAlerts(query);

    await logConsulta({
      chatId,
      userId,
      command: "/buscar",
      queryText: query,
      resultCount: rows.length,
      status: "ok",
    });

    await sendMessage(
      chatId,
      formatAlertList(`🔎 <b>Resultados para:</b> ${escapeHtml(query)}`, rows),
      alertasMenu(),
    );
    return;
  }

  if (trimmed === "/chatid") {
    await logConsulta({ chatId, userId, command: "/chatid", status: "ok" });

    const identity = await getBotIdentity();
    const botIdentity = identity ? `@${identity.username} (id ${identity.id})` : "desconocido";

    return await sendMessage(
      chatId,
      `🆔 El chat_id de este chat/grupo es:\n\n<code>${escapeHtml(chatId)}</code>\n\nCópialo para usarlo como TELEGRAM_CHAT_ID.\n\n🤖 Este bot es: <b>${escapeHtml(botIdentity)}</b>`,
    );
  }

  if (trimmed.startsWith("/suscribirme")) {
    const nivelSolicitado = trimmed.replace("/suscribirme", "").trim().toLowerCase();

    if (!nivelSolicitado || !(nivelSolicitado in NIVEL_PRECIOS) || nivelSolicitado === "gratis") {
      return await sendMessage(
        chatId,
        `Uso:\n<code>/suscribirme basico</code> (o consultoria / empresarial)\n\nPlanes disponibles, por mes:\n${PLANES_TEXTO_CORTO}`,
      );
    }

    return await solicitarPlan(chatId, userId, nivelSolicitado);
  }

  if (trimmed.startsWith("/recargar")) {
    return await solicitarRecarga(chatId, userId);
  }

  if (trimmed.startsWith("/pague")) {
    const codigo = normalizarCodigoOperacion(trimmed.replace("/pague", ""));

    if (!codigo) {
      return await sendMessage(
        chatId,
        "Escribe <code>/pague</code> seguido del número de operación que te muestra Yape (solo números).\n\nEjemplo:\n<code>/pague 000123456</code>",
      );
    }

    await logConsulta({ chatId, userId, command: "/pague", queryText: codigo, status: "ok" });
    return await reportarPagoYape(chatId, userId, codigo);
  }

  if (trimmed.startsWith("/activar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const parts = trimmed.split(/\s+/).slice(1);
    const [targetChatId, nivel, diasStr, metodoPago] = parts;

    if (!targetChatId) {
      return await sendMessage(
        chatId,
        "Uso:\n<code>/activar chat_id [nivel dias metodo_pago]</code>\n\nEjemplo:\n<code>/activar 123456789 basico 30 yape</code>\n\nO solo <code>/activar chat_id</code> para elegir el plan con botones.",
      );
    }

    if (!nivel || !diasStr) {
      return await sendMessage(
        chatId,
        `¿Qué plan le doy a <code>${escapeHtml(targetChatId)}</code>?`,
        {
          inline_keyboard: [
            [{ text: "Básico (S/29) — 30 días", callback_data: `activar:${targetChatId}:basico:30` }],
            [{ text: "Consultoría (S/79) — 30 días", callback_data: `activar:${targetChatId}:consultoria:30` }],
            [{ text: "Empresarial (S/199) — 30 días", callback_data: `activar:${targetChatId}:empresarial:30` }],
          ],
        },
      );
    }

    if (!(nivel in NIVEL_LIMITES_DIARIOS)) {
      return await sendMessage(chatId, "⚠️ Nivel inválido. Usa: gratis, basico, consultoria o empresarial.");
    }

    const dias = parseInt(diasStr, 10);

    if (!Number.isFinite(dias) || dias <= 0) {
      return await sendMessage(chatId, "⚠️ Los días deben ser un número entero positivo.");
    }

    const { fechaFin, error } = await activarSuscripcion(targetChatId, nivel, dias, metodoPago);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al activar: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(
      chatId,
      `✅ Activado <b>${escapeHtml(nivel)}</b> para <code>${escapeHtml(targetChatId)}</code> hasta <b>${escapeHtml(fechaFin)}</b>.`,
    );
  }

  if (trimmed === "/usuarios") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const [{ count: totalUsuarios }, { data: suscripciones, error: suscripcionesError }] =
      await Promise.all([
        supabase.from("digemid_bot_usuarios").select("id", { count: "exact", head: true }),
        supabase
          .from("digemid_suscripciones")
          .select("telegram_chat_id, telegram_username, nivel, estado, fecha_fin")
          .order("fecha_fin", { ascending: true }),
      ]);

    if (suscripcionesError) {
      return await sendMessage(chatId, `⚠️ Error al consultar usuarios: ${escapeHtml(suscripcionesError.message)}`);
    }

    return await sendMessage(chatId, formatResumenUsuarios(totalUsuarios ?? 0, suscripciones ?? []));
  }

  if (trimmed === "/membresias") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { data: suscripciones, error: suscripcionesError } = await supabase
      .from("digemid_suscripciones")
      .select("telegram_chat_id, telegram_username, nivel, estado, fecha_inicio, fecha_fin")
      .order("fecha_fin", { ascending: true });

    if (suscripcionesError) {
      return await sendMessage(chatId, `⚠️ Error al consultar membresías: ${escapeHtml(suscripcionesError.message)}`);
    }

    const chatIds = [...new Set((suscripciones ?? []).map((s) => s.telegram_chat_id))];
    const nombresPorChatId = new Map<string, string>();

    if (chatIds.length) {
      const { data: usuarios } = await supabase
        .from("digemid_bot_usuarios")
        .select("telegram_chat_id, nombre")
        .in("telegram_chat_id", chatIds);

      for (const u of usuarios ?? []) {
        if (u.nombre) nombresPorChatId.set(u.telegram_chat_id, u.nombre);
      }
    }

    return await sendMessage(chatId, formatMembresias(suscripciones ?? [], nombresPorChatId));
  }

  if (trimmed === "/directorio") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const [{ data: usuarios, error: usuariosError }, { data: suscripciones, error: suscripcionesError }] =
      await Promise.all([
        supabase
          .from("digemid_bot_usuarios")
          .select("telegram_chat_id, nombre, username, origen, plan_interes, prueba_estado, prueba_alertas_enviadas, plan_gratis_legado")
          .order("created_at", { ascending: false }),
        supabase
          .from("digemid_suscripciones")
          .select("telegram_chat_id, nivel, estado, fecha_fin")
          .order("fecha_fin", { ascending: false }),
      ]);

    if (usuariosError || suscripcionesError) {
      return await sendMessage(
        chatId,
        `⚠️ Error al consultar el directorio: ${escapeHtml((usuariosError ?? suscripcionesError)!.message)}`,
      );
    }

    const hoy = getLimaDateParts().isoDate;
    const subPorChatId = new Map<string, { nivel: string; estado: string; fecha_fin: string | null }>();

    for (const sub of suscripciones ?? []) {
      // Ya viene ordenado por fecha_fin desc: nos quedamos con la mas reciente por chat_id.
      if (!subPorChatId.has(sub.telegram_chat_id)) {
        subPorChatId.set(sub.telegram_chat_id, sub);
      }
    }

    const personas = (usuarios ?? []).filter((u) => !u.telegram_chat_id.startsWith("-"));

    const { texto, candidatos } = formatDirectorio(personas, subPorChatId, hoy);

    const botones = candidatos.slice(0, 15).map((c) => [
      { text: `📣 Recordar a ${c.nombre}`, callback_data: `recordatorio:${c.chatId}` },
    ]);

    return await sendMessage(
      chatId,
      texto,
      botones.length ? { inline_keyboard: botones } : undefined,
    );
  }

  if (trimmed === "/ingresos") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { startIso, nextIso } = getCurrentMonthBoundsLima();

    const { data: altas, error: ingresosError } = await supabase
      .from("digemid_suscripciones")
      .select("nivel")
      .neq("nivel", "gratis")
      .gte("fecha_inicio", startIso)
      .lt("fecha_inicio", nextIso);

    if (ingresosError) {
      return await sendMessage(chatId, `⚠️ Error al calcular ingresos: ${escapeHtml(ingresosError.message)}`);
    }

    return await sendMessage(chatId, formatIngresos(altas ?? [], startIso));
  }

  if (trimmed === "/pagosyape") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { startIso, nextIso } = getCurrentMonthBoundsLima();

    const { data: pagos, error: pagosError } = await supabase
      .from("digemid_pagos_yape")
      .select("nivel, monto_esperado, estado")
      .gte("creado_at", startIso)
      .lt("creado_at", nextIso);

    if (pagosError) {
      return await sendMessage(chatId, `⚠️ Error al calcular pagos Yape: ${escapeHtml(pagosError.message)}`);
    }

    return await sendMessage(chatId, formatPagosYape(pagos ?? [], startIso));
  }

  if (trimmed === "/saldodeepseek") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    try {
      const { balanceUsd, isAvailable, raw } = await consultarSaldoDeepseek();

      if (balanceUsd === null) {
        return await sendMessage(chatId, "⚠️ No pude interpretar el saldo devuelto por DeepSeek.");
      }

      await guardarSnapshotSaldoDeepseek(balanceUsd, isAvailable, raw);
      const diasRestantes = await proyectarDiasRestantesDeepseek(balanceUsd);

      const lineas = [
        "🔋 <b>Saldo DeepSeek</b>",
        "",
        `Saldo actual: <b>$${balanceUsd.toFixed(2)} USD</b>`,
        `Disponible: ${isAvailable ? "sí" : "no"}`,
      ];

      if (diasRestantes !== null) {
        lineas.push(`Proyección al ritmo de consumo actual: <b>~${diasRestantes.toFixed(1)} días restantes</b>`);
      } else {
        lineas.push("Aún no hay suficiente historial para proyectar días restantes.");
      }

      return await sendMessage(chatId, lineas.join("\n"));
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error al consultar el saldo de DeepSeek: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed === "/revision") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    return await enviarBandejaRevision(chatId);
  }

  if (trimmed === "/normasrevisar") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { data: paginas, error } = await supabase
      .from("digemid_norma_paginas")
      .select("norma_id, digemid_normas(document_key, titulo)")
      .lt("quality_score", UMBRAL_BAJA_CALIDAD_NORMA)
      .eq("revisado_manual", false);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(error.message)}`);
    }

    if (!paginas || !paginas.length) {
      return await sendMessage(chatId, "✅ No hay páginas de baja confiabilidad pendientes de revisión.");
    }

    const porNorma = new Map<string, { titulo: string; count: number }>();
    for (const p of paginas as any[]) {
      const key = p.digemid_normas?.document_key ?? "?";
      const previo = porNorma.get(key);
      porNorma.set(key, {
        titulo: p.digemid_normas?.titulo ?? "",
        count: (previo?.count ?? 0) + 1,
      });
    }

    const lineas = ["📋 <b>Normas con páginas de baja confiabilidad</b>", "", "Toca una para revisarla:"];
    const botones = [...porNorma.entries()].map(([documentKey, info]) => [
      { text: `${documentKey} — ${info.count} página(s)`, callback_data: `normarevisar:${documentKey}` },
    ]);

    return await sendMessage(chatId, lineas.join("\n"), { inline_keyboard: botones });
  }

  if (trimmed.startsWith("/normarevisar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/normarevisar", "").trim();

    if (!documentKey) {
      return await sendMessage(
        chatId,
        "Escribe el document_key de la norma.\n\nEjemplo:\n<code>/normarevisar RM-100-2024</code>\n\nUsa <code>/normasrevisar</code> para ver cuáles tienen páginas pendientes.",
      );
    }

    return await enviarRevisionNorma(chatId, documentKey);
  }

  if (trimmed.startsWith("/revisarnorma")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/revisarnorma", "").trim();

    if (!documentKey) {
      return await sendMessage(
        chatId,
        "Escribe el document_key de la norma.\n\nEjemplo:\n<code>/revisarnorma RM-614-2026</code>\n\nA diferencia de /normarevisar, manda TODAS las páginas, aunque ninguna esté marcada como de baja calidad.",
      );
    }

    return await enviarRevisionCompleta(chatId, documentKey);
  }

  if (trimmed === "/tablasrevisar") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { data: paginas, error } = await supabase
      .from("digemid_norma_paginas")
      .select("norma_id, digemid_normas(document_key, titulo)")
      .eq("has_tables", true)
      .eq("tabla_verificada", false);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(error.message)}`);
    }

    if (!paginas || !paginas.length) {
      return await sendMessage(chatId, "✅ No hay tablas pendientes de verificación.");
    }

    const porNorma = new Map<string, { titulo: string; count: number }>();
    for (const p of paginas as any[]) {
      const key = p.digemid_normas?.document_key ?? "?";
      const previo = porNorma.get(key);
      porNorma.set(key, {
        titulo: p.digemid_normas?.titulo ?? "",
        count: (previo?.count ?? 0) + 1,
      });
    }

    const lineas = [
      "📋 <b>Normas con tablas sin verificar</b>",
      "",
      "El texto ya es legible, pero nadie confirmó que las columnas de la tabla (exportador/importador, montos, plazos, etc.) quedaron bien asignadas. Toca una para revisarla:",
    ];
    const botones = [...porNorma.entries()].map(([documentKey, info]) => [
      { text: `${documentKey} — ${info.count} página(s)`, callback_data: `tablarevisar:${documentKey}` },
    ]);

    return await sendMessage(chatId, lineas.join("\n"), { inline_keyboard: botones });
  }

  if (trimmed.startsWith("/tablarevisar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/tablarevisar", "").trim();

    if (!documentKey) {
      return await sendMessage(
        chatId,
        "Escribe el document_key de la norma.\n\nEjemplo:\n<code>/tablarevisar DS-13-2022</code>\n\nUsa <code>/tablasrevisar</code> para ver cuáles tienen tablas pendientes.",
      );
    }

    return await enviarRevisionTablas(chatId, documentKey);
  }

  if (trimmed === "/normassinpdf") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const { data: normas, error } = await supabase
      .from("digemid_normas")
      .select("document_key, titulo, process_status, pdf_url")
      .or("pdf_url.is.null,pdf_url.eq.,process_status.eq.pdf_download_error,process_status.eq.text_extraction_error")
      .order("anio", { ascending: false })
      .limit(30);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(error.message)}`);
    }

    if (!normas || !normas.length) {
      return await sendMessage(chatId, "✅ No hay normas pendientes de PDF en este momento.");
    }

    const lineas = [
      "📄 <b>Normas sin PDF confirmado</b>",
      "",
      "Toca una para ver cómo subir su PDF manualmente (una por una, sin riesgo de mezclarlas):",
    ];
    const botones = normas.map((n: any) => [
      {
        text: `${n.document_key}${n.process_status ? ` (${n.process_status})` : " (sin PDF)"}`,
        callback_data: `normapdf:${n.document_key}`,
      },
    ]);

    return await sendMessage(chatId, lineas.join("\n"), { inline_keyboard: botones });
  }

  if (trimmed === "/derogacionespendientes" || trimmed.startsWith("/derogacionespendientes ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    // Con una clave (/derogacionespendientes DS-014-2011-SA) muestra solo las que afectan a esa norma.
    const claveFiltro = trimmed.slice("/derogacionespendientes".length).trim();
    let filtroAfectada: string | null = null;
    if (claveFiltro) {
      const { data: normaFiltro } = await supabase
        .from("digemid_normas")
        .select("id")
        .ilike("document_key", claveFiltro)
        .maybeSingle();
      if (!normaFiltro?.id) {
        return await sendMessage(chatId, `No encontré la norma "${escapeHtml(claveFiltro)}".`);
      }
      filtroAfectada = normaFiltro.id;
    }

    let consultaRelaciones = supabase
      .from("digemid_norma_relaciones")
      .select(
        "id, norma_origen_document_key, tipo_relacion, descripcion_afectada, articulos_afectados, alcance, fragmento_fuente, fragmento_verificado",
      )
      .eq("estado", "pendiente");
    if (filtroAfectada) consultaRelaciones = consultaRelaciones.eq("norma_afectada_id", filtroAfectada);
    const { data: relaciones, error } = await consultaRelaciones
      .order("created_at", { ascending: true })
      .limit(15);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(error.message)}`);
    }

    if (!relaciones || !relaciones.length) {
      return await sendMessage(chatId, "✅ No hay relaciones de derogación/modificación pendientes de confirmar.");
    }

    for (const relacion of relaciones) {
      const verbo = VERBOS_RELACION[relacion.tipo_relacion] ?? relacion.tipo_relacion;
      const avisoCita = relacion.fragmento_verificado
        ? ""
        : "\n⚠️ <b>Esta cita NO se pudo verificar textualmente contra el documento</b> — revísala antes de confirmar.\n";
      const avisoPendiente = relacion.tipo_relacion === "pendiente_verificacion"
        ? "\n⚠️ <b>La IA no pudo determinar el efecto jurídico exacto con certeza</b> — requiere revisión legal, " +
          "no asumas que deroga o modifica.\n"
        : "";
      let detalleAlcance = "";
      if (relacion.articulos_afectados) {
        detalleAlcance += `\nArtículos/numerales afectados: ${escapeHtml(relacion.articulos_afectados)}`;
      }
      if (relacion.alcance) {
        detalleAlcance += `\nAlcance: ${escapeHtml(relacion.alcance)}`;
      }
      const texto =
        `⚠️ <b>Posible relación normativa</b>\n\n` +
        `<b>${escapeHtml(relacion.norma_origen_document_key)}</b> ${verbo}:\n` +
        `<b>${escapeHtml(relacion.descripcion_afectada)}</b>${detalleAlcance}\n` +
        avisoCita +
        avisoPendiente +
        (relacion.fragmento_fuente
          ? `\nFragmento: <i>"${escapeHtml(relacion.fragmento_fuente)}"</i>`
          : "") +
        "\n\n¿Confirmas esta relación?";

      await sendMessage(chatId, texto, {
        inline_keyboard: [[
          { text: "✅ Confirmar", callback_data: `derog:confirmar:${relacion.id}` },
          { text: "❌ Rechazar", callback_data: `derog:rechazar:${relacion.id}` },
        ]],
      });
    }

    return new Response("OK", { status: 200 });
  }

  if (trimmed.startsWith("/normapdf")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/normapdf", "").trim();

    if (!documentKey) {
      return await sendMessage(
        chatId,
        "Escribe el document_key de la norma.\n\nEjemplo:\n<code>/normapdf RM-100-2024</code>\n\n" +
          "Usa <code>/normassinpdf</code> para ver cuáles no tienen PDF.",
      );
    }

    return await enviarInstruccionNormaPdf(chatId, documentKey);
  }

  if (trimmed === "/normasfaltantes" || trimmed.startsWith("/normasfaltantes ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const argumento = trimmed.slice("/normasfaltantes".length).trim();
    const descartar = argumento.match(/^descartar\s+(.+)$/i);

    if (descartar) {
      const etiqueta = descartar[1].trim().toUpperCase();
      const { data: filas, error: errorDescartar } = await supabase
        .from("digemid_normas_faltantes")
        .update({ estado: "descartada" })
        .eq("etiqueta", etiqueta)
        .select("etiqueta");

      if (errorDescartar) {
        return await sendMessage(chatId, `⚠️ Error al descartar: ${escapeHtml(errorDescartar.message)}`);
      }

      if (!filas || !filas.length) {
        return await sendMessage(chatId, `No encontré <code>${escapeHtml(etiqueta)}</code> en la lista.`);
      }

      return await sendMessage(chatId, `🗑️ <code>${escapeHtml(etiqueta)}</code> descartada: no volverá a aparecer en la lista.`);
    }

    const { data: faltantes, error: errorFaltantes } = await supabase
      .from("digemid_normas_faltantes")
      .select("etiqueta, veces_citada")
      .eq("estado", "pendiente")
      .order("veces_citada", { ascending: false })
      .limit(25);

    if (errorFaltantes) {
      return await sendMessage(chatId, `⚠️ Error al consultar: ${escapeHtml(errorFaltantes.message)}`);
    }

    if (!faltantes || !faltantes.length) {
      return await sendMessage(chatId, "✅ No hay normas citadas por POES que falten en la base.");
    }

    const lineasFaltantes = [
      "📚 <b>Normas citadas por POES que no están en la base</b>",
      "",
      ...faltantes.map((n: any, i: number) =>
        `${i + 1}. <b>${escapeHtml(n.etiqueta)}</b> — citada en ${Number(n.veces_citada)} POES`
      ),
      "",
      "Para cargar una: regístrala en la base y sube su PDF con <code>/normapdf CLAVE</code>. " +
        "Cuando exista en la base, sale sola de esta lista en el siguiente análisis.",
      "Si una no corresponde: <code>/normasfaltantes descartar LEY 26842</code>.",
    ];

    return await sendMessage(chatId, lineasFaltantes.join("\n"));
  }

  if (trimmed === "/requisitos") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    return await mostrarRequisitoPendiente(chatId);
  }

  if (trimmed === "/requisitosexportar" || trimmed.startsWith("/requisitosexportar ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    return await exportarRequisitosChatgpt(chatId, trimmed.slice("/requisitosexportar".length).trim() || undefined);
  }

  if (trimmed === "/normaextraer" || trimmed.startsWith("/normaextraer ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    return await extraerTextoPendiente(chatId, trimmed.slice("/normaextraer".length).trim() || undefined);
  }

  if (trimmed === "/chequeo") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    try {
      return await sendMessage(chatId, await construirChequeoBase(), {
        inline_keyboard: [[{ text: "▶️ Extraer texto pendiente", callback_data: "ext:todo" }]],
      });
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error en el chequeo: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed === "/poesdiagnostico") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }
    return await sendMessage(chatId, await diagnosticarDispatchPoes());
  }

  if (trimmed === "/poes") {
    return await enviarInstruccionPoes(chatId);
  }

  if (trimmed === "/poesavance" || trimmed.startsWith("/poesavance ")) {
    return await guardarAvancePoes(chatId, trimmed.slice("/poesavance".length));
  }

  if (trimmed === "/normaestado" || trimmed.startsWith("/normaestado ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/normaestado", "").trim();

    try {
      const reporte = documentKey
        ? await construirReporteEstadoNorma(documentKey)
        : await construirReporteEstadoGlobal();
      return await sendMessage(chatId, reporte);
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error al calcular el estado: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed === "/normavigencia" || trimmed.startsWith("/normavigencia ")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const documentKey = trimmed.replace("/normavigencia", "").trim();
    if (!documentKey) {
      return await sendMessage(chatId, "Escribe el document_key de la norma.\n\nEjemplo:\n<code>/normavigencia DS-16-2011</code>");
    }

    try {
      const reporte = await construirReporteVigenciaNorma(documentKey);
      return await sendMessage(chatId, reporte);
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error al calcular la cadena de vigencia: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed === "/reportenormas") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    try {
      const html = await construirReporteMaestroNormas();
      await enviarDocumentoTexto(
        chatId,
        html,
        `reporte_normas_${getLimaDateParts().isoDate}.html`,
        "text/html",
        "📋 Reporte maestro de todas las normas — ábrelo en un navegador para verlo como tabla.",
      );
      return new Response("OK", { status: 200 });
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error al generar el reporte: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed === "/actualizarcomandos") {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    try {
      await actualizarComandosTelegram();
      return await sendMessage(
        chatId,
        "✅ Menú \"/\" actualizado. Si Telegram no lo refresca solo, cierra y vuelve a abrir el chat (o reinicia la app).",
      );
    } catch (error) {
      return await sendMessage(chatId, `⚠️ Error al actualizar el menú: ${escapeHtml(String(error))}`);
    }
  }

  if (trimmed.startsWith("/invitar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const parts = trimmed.split(/\s+/).slice(1);
    const telefono = parts[0];
    const nombre = parts.slice(1).join(" ").trim();

    if (!telefono) {
      return await sendMessage(
        chatId,
        "Uso:\n<code>/invitar telefono nombre</code>\n\nEjemplo:\n<code>/invitar +51987654321 Juan Perez</code>",
      );
    }

    const codigo = crypto.randomUUID().replace(/-/g, "").slice(0, 10);

    const { error: invitacionError } = await supabase.from("digemid_bot_invitaciones").insert({
      codigo,
      telefono,
      nombre: nombre || null,
      creado_por: chatId,
    });

    if (invitacionError) {
      return await sendMessage(chatId, `⚠️ Error al crear invitación: ${escapeHtml(invitacionError.message)}`);
    }

    const identity = await getBotIdentity();

    if (!identity) {
      return await sendMessage(chatId, "⚠️ No pude generar el enlace (no se pudo identificar al bot).");
    }

    const telegramLink = `https://t.me/${identity.username}?start=${codigo}`;
    const telefonoLimpio = telefono.replace(/\D/g, "");
    const mensajeWhatsapp = `Hola${nombre ? " " + nombre : ""}! Aquí tienes acceso al bot de alertas DIGEMID: ${telegramLink}`;
    const waLink = `https://wa.me/${telefonoLimpio}?text=${encodeURIComponent(mensajeWhatsapp)}`;

    return await sendMessage(
      chatId,
      `✅ Invitación creada${nombre ? ` para <b>${escapeHtml(nombre)}</b>` : ""} (${escapeHtml(telefono)}).\n\n📲 Envíaselo por WhatsApp con un clic:\n${escapeHtml(waLink)}\n\n🔗 O el enlace directo de Telegram:\n${escapeHtml(telegramLink)}\n\nTe aviso apenas toque \"Iniciar\".`,
    );
  }

  if (trimmed.startsWith("/renombrar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const parts = trimmed.split(/\s+/).slice(1);
    const targetChatId = parts[0];
    const nuevoNombre = parts.slice(1).join(" ").trim();

    if (!targetChatId || !nuevoNombre) {
      return await sendMessage(
        chatId,
        "Uso:\n<code>/renombrar chat_id nuevo nombre</code>\n\nEjemplo:\n<code>/renombrar 123456789 Juan Perez</code>",
      );
    }

    const { error } = await supabase
      .from("digemid_bot_usuarios")
      .update({ nombre: nuevoNombre, nombre_confirmado: true })
      .eq("telegram_chat_id", targetChatId);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al renombrar: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(
      chatId,
      `✅ <code>${escapeHtml(targetChatId)}</code> ahora se llama <b>${escapeHtml(nuevoNombre)}</b>.`,
    );
  }

  if (trimmed.startsWith("/gratis")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const targetChatId = trimmed.split(/\s+/)[1];

    if (!targetChatId) {
      return await sendMessage(
        chatId,
        "Uso:\n<code>/gratis chat_id</code>\n\nDeja a esa persona exenta de la prueba con límite de tiempo/alertas (acceso gratis para siempre, caso manual).",
      );
    }

    const { error } = await supabase
      .from("digemid_bot_usuarios")
      .update({ plan_gratis_legado: true })
      .eq("telegram_chat_id", targetChatId);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(
      chatId,
      `✅ <code>${escapeHtml(targetChatId)}</code> queda con acceso gratis permanente (caso manual).`,
    );
  }

  if (trimmed.startsWith("/registrarme")) {
    const nuevoNombre = trimmed.replace("/registrarme", "").trim();

    if (!nuevoNombre) {
      return await sendMessage(
        chatId,
        "Uso:\n<code>/registrarme Tu Nombre Completo</code>\n\nEjemplo:\n<code>/registrarme Juan Pérez</code>",
      );
    }

    const { error } = await supabase
      .from("digemid_bot_usuarios")
      .update({ nombre: nuevoNombre, nombre_confirmado: true })
      .eq("telegram_chat_id", chatId);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al registrar tu nombre: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(
      chatId,
      `✅ Quedaste registrado como <b>${escapeHtml(nuevoNombre)}</b>.\n\nUsa este nombre cuando nos escribas por dudas de tu cuenta o membresía. Puedes verlo cuando quieras con <code>/miperfil</code>.`,
    );
  }

  if (trimmed === "/miperfil") {
    return await enviarMiPerfil(chatId);
  }

  if (trimmed.startsWith("/desactivar")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ Comando solo disponible para administradores.");
    }

    const parts = trimmed.split(/\s+/).slice(1);
    const [targetChatId] = parts;

    if (!targetChatId) {
      return await sendMessage(chatId, "Uso:\n<code>/desactivar chat_id</code>");
    }

    const { error } = await supabase
      .from("digemid_suscripciones")
      .update({ estado: "cancelado" })
      .eq("telegram_chat_id", targetChatId);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al desactivar: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(chatId, `✅ Suscripción de <code>${escapeHtml(targetChatId)}</code> cancelada.`);
  }

  if (trimmed.startsWith("/consulta")) {
    if (chatType !== "private") {
      const identity = await getBotIdentity();
      const link = identity ? `\n\nEscríbeme por privado: https://t.me/${identity.username}` : "";

      return await sendMessage(
        chatId,
        `🤖 Las consultas con IA solo funcionan en el chat privado con el bot, para que cada quien vea sus propias respuestas.${link}`,
      );
    }

    const questionOriginal = trimmed.replace("/consulta", "").trim();
    let question = questionOriginal;
    let encabezadoUltimaNorma = "";

    // La IA interpreta la pregunta primero; si falla, siguen las reglas de siempre.
    if (questionOriginal) {
      const ruta = await routeConsultaConIA(questionOriginal, {
        deepseekApiKey: DEEPSEEK_API_KEY,
        geminiApiKey: GEMINI_API_KEY,
        geminiModel: GEMINI_MODEL,
      }).catch(() => null);

      if (ruta?.route === "ambigua" && ruta.clarification) {
        await logConsulta({
          chatId,
          userId,
          command: "/consulta_aclaracion",
          queryText: questionOriginal,
          status: "aclaracion",
        });
        return await sendMessage(
          chatId,
          `🤔 ${escapeHtml(ruta.clarification)}\n\nEscríbelo de nuevo con /consulta (esta aclaración no cuenta como consulta).`,
        );
      }

      if (ruta?.route === "ultima_norma") {
        // La IA entendió "la última norma, y qué dice": se toma la más reciente
        // registrada (de cualquier tipo) y se consulta SU contenido con IA.
        const [ultima] = await getLatestNormativa(1);
        if (ultima) {
          const preguntaNorma = `De que trata la ${ultima.title}? Resume su contenido y los puntos principales.`;
          const resolucion = await resolverNormaPuntual(supabase, preguntaNorma).catch(() => null);
          if (resolucion?.status === "resolved") {
            question = preguntaNorma;
            encabezadoUltimaNorma = `📜 <b>Última norma registrada:</b> ${escapeHtml(ultima.title)}\n📅 ${escapeHtml(ultima.published_date_display ?? ultima.published_date ?? "sin fecha")}\n\n`;
          } else {
            await logConsulta({
              chatId,
              userId,
              command: "/consulta_aclaracion",
              queryText: questionOriginal,
              resultCount: 1,
              status: "ok_ultima_norma_sin_texto",
            });
            return await sendMessage(
              chatId,
              formatNormativaList("📜 <b>Última norma registrada</b>", [ultima]) +
                "\n\n⏳ Aún no tengo su texto transcrito para resumirla con IA; puedes abrir el enlace oficial.",
            );
          }
        }
      }

      const frase = ruta ? frasePorRuta(ruta) : null;
      if (frase) question = frase;
    }

    if (!question) {
      return await sendMessage(
        chatId,
        "🤖 <b>Consulta IA</b>\n\nEscribe tu pregunta despues de /consulta y te respondo citando la alerta o norma oficial.\n\nEjemplo:\n<code>/consulta que paso con el Opdivo falsificado</code>",
      );
    }

    if (esConsultaDeConteoAlertas(question)) {
      const ambito = ambitoTemporalAlertas(question)!;
      const { total, etiqueta } = ambito === "hoy"
        ? { total: (await getTodayAlerts()).length, etiqueta: "hoy" }
        : ambito === "semana"
        ? { total: (await getAlertasSemana(10)).total, etiqueta: "esta semana" }
        : { total: (await getMonthAlerts()).length, etiqueta: "este mes" };

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: total,
        status: "ok_redirigido_conteo",
      });

      return await sendMessage(
        chatId,
        `🔢 Hay <b>${total}</b> ${total === 1 ? "alerta" : "alertas"} registradas ${etiqueta}.`,
        alertasMenu(),
      );
    }

    const ambito = ambitoTemporalAlertas(question);

    if (ambito === "hoy") {
      const rows = await getTodayAlerts();

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: rows.length,
        status: "ok_redirigido_hoy",
      });

      await sendMessage(chatId, formatAlertList("📅 <b>Alertas DIGEMID de hoy</b>", rows), alertasMenu());
      return;
    }

    if (ambito === "semana") {
      const { rows, total } = await getAlertasSemana(10);

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: rows.length,
        status: "ok_redirigido_semana",
      });

      await sendMessage(chatId, formatWeekAlertList(rows, total, 10), alertasMenu());
      return;
    }

    if (ambito === "mes") {
      const rows = await getMonthAlerts();

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: rows.length,
        status: "ok_redirigido_mes",
      });

      await sendMessage(chatId, formatAlertList("🗓️ <b>Alertas DIGEMID del mes</b>", rows), alertasMenu());
      return;
    }

    if (esConsultaDeUltimasAlertas(question)) {
      const limite = limiteAlertasSolicitado(question);
      const rows = await getLatestAlerts(limite);
      const titulo = limite === 1 ? "🆕 <b>Última alerta DIGEMID</b>" : "🆕 <b>Últimas alertas DIGEMID</b>";

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: rows.length,
        status: "ok_redirigido_ultimas",
      });

      await sendMessage(
        chatId,
        formatAlertList(titulo, rows),
        alertasMenu(),
      );
      return;
    }

    if (esConsultaDeUltimaNormativa(question)) {
      const rows = await getLatestNormativa(8);

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: rows.length,
        status: "ok_redirigido_normativa",
      });

      await sendMessage(
        chatId,
        formatNormativaList("📜 <b>Últimas leyes, reglamentos y decretos</b>", rows),
      );
      return;
    }

    try {
      const estadoAccesoConsulta = await getEstadoAcceso(chatId);
      const nivel = estadoAccesoConsulta.nivelPagado ??
        (estadoAccesoConsulta.legado ? "gratis" : "prueba");

      const [cupo, consultasHoyCompartidas] = await Promise.all([
        getCupo(chatId, estadoAccesoConsulta),
        estadoAccesoConsulta.nivelPagado ? Promise.resolve(0) : contarConsultasHoy(),
      ]);

      if (consultasHoyCompartidas >= LIMITE_DIARIO_COMPARTIDO) {
        await logConsulta({
          chatId,
          userId,
          command: "/consulta",
          queryText: question,
          status: "limite_global",
        });

        return await sendMessage(
          chatId,
          `⚠️ Por hoy se agotaron las consultas gratuitas de RegAlert. Vuelven mañana, y con un plan puedes seguir ahora:\n\n${PLANES_TEXTO_CORTO}`,
          planesKeyboard(),
        );
      }

      if (cupo.restantes === 0 && cupo.recarga === 0) {
        await logConsulta({
          chatId,
          userId,
          command: "/consulta",
          queryText: question,
          status: "limite_usuario",
        });

        return await sendMessage(
          chatId,
          estadoAccesoConsulta.nivelPagado
            ? `${textoCupoAgotado(cupo)}\n\nSi no quieres esperar, recarga ${RECARGA_CONSULTAS} consultas por S/${RECARGA_PRECIO}. Tus alertas siguen llegando igual.`
            : `${textoCupoAgotado(cupo)}\n\nTus alertas automáticas siguen llegando igual. Si quieres más consultas con IA:\n\n${PLANES_TEXTO_CORTO}`,
          estadoAccesoConsulta.nivelPagado ? recargaKeyboard() : planesKeyboard(),
        );
      }

      const { answer, sources, reportHtml, reportFileName, confianza, partes } = await answerConsulta(question);

      const consultaId = await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        resultCount: sources.length,
        status: "ok",
        raw: {
          answerText: answer,
          audioText: partes && confianza ? textoParaAudio(partes, confianza) : undefined,
          nivel,
          recarga: cupo.restantes === 0 ? true : undefined,
        },
      });

      const filasBotones: Array<Array<{ text: string; url?: string; callback_data?: string }>> = sources
        .slice(0, 3)
        .map((source) => [
          { text: `📄 ${nombreNorma(source.documentKey)}${source.page ? " (pág. " + source.page + ")" : ""}`, url: source.url },
        ]);

      const puedeEscucharAudio = isAdmin(chatId) || nivel !== "gratis";
      if (consultaId && puedeEscucharAudio) {
        filasBotones.push([{ text: "🔊 Escuchar respuesta", callback_data: `tts:${consultaId}` }]);
      }

      // Respuesta bloqueada por seguridad: no dejar al usuario con las manos
      // vacías; ofrecer las normas más recientes y una pista para precisar.
      if (answer.includes("NO CONFIRMADO AUTOMÁTICAMENTE")) {
        filasBotones.push([{ text: "📜 Últimas normativas", callback_data: "normativa:ultimas" }]);
      }
      const sourceButtons = filasBotones.length ? { inline_keyboard: filasBotones } : undefined;

      let pie = pieCupo(cupo, estadoAccesoConsulta.nivelPagado);

      if (answer.includes("NO CONFIRMADO AUTOMÁTICAMENTE")) {
        pie += "\n\n💡 Prueba nombrando la norma o el artículo (ej. <code>Resolución Ministerial 123-2026</code>) para una respuesta verificable.";
      }

      const mensaje = partes && confianza
        ? mensajeConsulta(partes, confianza, pie)
        : `🤖 ${formatConsultaAnswer(answer)}${pie}`;
      await sendMessage(chatId, `${encabezadoUltimaNorma}${mensaje}`, sourceButtons);

      // Cuando la pregunta cito una norma puntual (resolverNormaPuntual
      // dentro de answerConsulta) hay un reporte HTML con el detalle completo
      // pagina por pagina: se manda como documento aparte, sin bloquear la
      // respuesta corta de arriba si esto llegara a fallar.
      if (reportHtml && reportFileName) {
        try {
          await enviarDocumentoTexto(
            chatId,
            reportHtml,
            reportFileName,
            "text/html",
            "📊 Reporte detallado: respuesta, avisos y texto de la norma. Ábrelo en tu navegador.",
          );
        } catch (error) {
          console.error("CONSULTA_REPORTE_ERROR:", error);
        }
      }

      return new Response("OK", { status: 200 });
    } catch (error) {
      console.error("CONSULTA_ERROR:", error);

      await logConsulta({
        chatId,
        userId,
        command: "/consulta",
        queryText: question,
        status: "error",
        raw: { error: String(error) },
      });

      return await sendMessage(
        chatId,
        "⚠️ No pude procesar la consulta en este momento. Intenta de nuevo en unos minutos.",
        alertasMenu(),
      );
    }
  }

  return await sendMessage(
    chatId,
    "No reconocí esa consulta.\n\nUsa /start para ver el menú principal.",
    mainMenu(),
  );
}

async function handleCallback(update: TelegramUpdate) {
  const callback = update.callback_query!;
  const data = callback.data ?? "";
  const chatId = String(callback.message?.chat.id ?? "");

  await answerCallback(callback.id);

  console.log("HANDLE_CALLBACK_DATA:", data);
  console.log("HANDLE_CALLBACK_CHAT_ID:", chatId);

  if (!chatId) {
    return;
  }

  const callbackUserId = String(callback.from?.id ?? "");

  if (data === "rev:home") {
    if (!isAdmin(chatId)) return;
    return await enviarBandejaRevision(chatId);
  }

  if (data.startsWith("rev:n:")) {
    if (!isAdmin(chatId)) return;
    return await enviarDetalleRevisionNorma(chatId, data.slice("rev:n:".length));
  }

  if (data.startsWith("rev:all:")) {
    if (!isAdmin(chatId)) return;
    const normaId = data.slice("rev:all:".length);
    const resultado = await getRevisionNormaById(normaId);
    if (!resultado) return await sendMessage(chatId, "⚠️ No encontré esa norma.");
    return await enviarRevisionCompleta(chatId, resultado.norma.document_key);
  }

  if (data.startsWith("rev:p:")) {
    if (!isAdmin(chatId)) return;
    const parts = data.split(":");
    const reason = parts[2] as RevisionReason;
    const normaId = parts[3];
    const pageNumber = Number(parts[4]);
    if (!["texto", "tabla", "formula", "grafico", "anexo"].includes(reason) || !normaId || !Number.isInteger(pageNumber)) {
      return await sendMessage(chatId, "⚠️ Revisión de página no reconocida.");
    }
    return await enviarPaqueteRevisionPagina(chatId, normaId, reason, pageNumber);
  }

  if (data.startsWith("rev:t:")) {
    if (!isAdmin(chatId)) return;
    const parts = data.split(":");
    const reason = parts[2] as RevisionReason;
    const normaId = parts.slice(3).join(":");
    if (!["texto", "tabla", "formula", "grafico", "anexo"].includes(reason)) {
      return await sendMessage(chatId, "⚠️ Tipo de revisión no reconocido.");
    }
    return await enviarRevisionPorMotivo(chatId, normaId, reason);
  }

  if (data.startsWith("normarevisar:")) {
    if (!isAdmin(chatId)) {
      return;
    }

    const documentKey = data.slice("normarevisar:".length);
    return await enviarRevisionNorma(chatId, documentKey);
  }

  if (data.startsWith("tablarevisar:")) {
    if (!isAdmin(chatId)) {
      return;
    }

    const documentKey = data.slice("tablarevisar:".length);
    return await enviarRevisionTablas(chatId, documentKey);
  }

  if (data === "ext:todo") {
    if (!isAdmin(chatId)) {
      return;
    }
    return await extraerTextoPendiente(chatId);
  }

  if (data.startsWith("normapdf:")) {
    if (!isAdmin(chatId)) {
      return;
    }

    const documentKey = data.slice("normapdf:".length);
    return await enviarInstruccionNormaPdf(chatId, documentKey);
  }

  if (data.startsWith("derog:confirmar:") || data.startsWith("derog:rechazar:")) {
    if (!isAdmin(chatId)) {
      return;
    }

    const accion = data.startsWith("derog:confirmar:") ? "confirmar" : "rechazar";
    const relacionId = data.slice(`derog:${accion}:`.length);
    await resolverRelacionDerogacion(chatId, callback.message?.message_id, relacionId, accion);
    return;
  }

  if (data.startsWith("req:validar:") || data.startsWith("req:descartar:") || data.startsWith("req:saltar:")) {
    if (!isAdmin(chatId)) {
      return;
    }

    const accionReq = data.startsWith("req:validar:") ? "validar" : data.startsWith("req:descartar:") ? "descartar" : "saltar";
    await resolverRequisito(chatId, data.slice(`req:${accionReq}:`.length), accionReq);
    return;
  }

  if (data.startsWith("reqlote:ok:") || data.startsWith("reqlote:no:")) {
    if (!isAdmin(chatId)) {
      return;
    }
    const accionLote = data.startsWith("reqlote:ok:") ? "ok" : "no";
    await confirmarLoteRequisitos(chatId, accionLote, data.slice(`reqlote:${accionLote}:`.length));
    return;
  }

  if (/^web:[0-9a-f-]{36}$/.test(data)) {
    return await enviarCodigoWeb(chatId, callbackUserId, callback.message?.chat.type ?? "", data.slice("web:".length));
  }

  if (data.startsWith("poes:confirmar:") || data.startsWith("poes:cancelar:")) {
    const accion = data.startsWith("poes:confirmar:") ? "confirmar" : "cancelar";
    const poesId = data.slice(`poes:${accion}:`.length);
    return await resolverConfirmacionPoes(chatId, poesId, accion);
  }

  if (data.startsWith("tts:")) {
    const consultaId = data.slice(4);

    try {
      const { data: row } = await supabase
        .from("digemid_bot_consultas")
        .select("raw")
        .eq("id", consultaId)
        .maybeSingle();

      const raw = row?.raw as Record<string, unknown> | null;
      const answerText = raw?.audioText ?? raw?.answerText;

      if (!answerText || typeof answerText !== "string") {
        return await sendMessage(chatId, "⚠️ Ya no tengo guardado el texto de esa respuesta. Vuelve a hacer la consulta.");
      }

      await sendMessage(chatId, "🎙️ Generando audio...");
      const wavBytes = await generarAudioRespuesta(answerText);
      return await enviarAudioRespuesta(chatId, wavBytes, "🔊 Respuesta en audio");
    } catch (error) {
      console.error("TTS_ERROR:", error);
      return await sendMessage(chatId, "⚠️ No pude generar el audio en este momento. Intenta de nuevo en unos minutos.");
    }
  }

  if (data === "demo:ejemplo") {
    const preguntaEjemplo = "que alertas hay sobre productos falsificados";

    await sendMessage(
      chatId,
      `🧪 <b>Demo</b> — Te muestro cómo respondo a:\n<i>"${escapeHtml(preguntaEjemplo)}"</i>`,
    );

    try {
      const { answer, sources, partes, confianza } = await answerConsulta(preguntaEjemplo);

      const sourceButtons = sources.length
        ? {
          inline_keyboard: sources
            .slice(0, 3)
            .map((source) => [
              { text: `📄 ${nombreNorma(source.documentKey)}${source.page ? " (pág. " + source.page + ")" : ""}`, url: source.url },
            ]),
        }
        : undefined;

      await sendMessage(
        chatId,
        partes && confianza ? mensajeConsulta(partes, confianza) : `🤖 ${formatConsultaAnswer(answer)}`,
        sourceButtons,
      );
      return await sendMessage(
        chatId,
        "✅ Así de fácil. Ahora prueba tú: escribe <code>/consulta</code> seguido de tu pregunta.",
      );
    } catch (_error) {
      return await sendMessage(
        chatId,
        "Escribe <code>/consulta</code> seguido de tu pregunta y te respondo citando la fuente oficial.",
      );
    }
  }

  if (data === "trial:iniciar") {
    const { data: usuarioActual } = await supabase
      .from("digemid_bot_usuarios")
      .select("prueba_estado")
      .eq("telegram_chat_id", chatId)
      .maybeSingle();

    if (usuarioActual?.prueba_estado) {
      // Ya tuvo una prueba (activa o finalizada): no se puede reiniciar.
      return await sendMessage(
        chatId,
        "⚠️ Ya usaste tu prueba de IA anteriormente, así que no se puede reiniciar. " +
          "Tus alertas siguen llegando gratis. Si quieres consultas con IA, elige un plan:",
        planesKeyboard(),
      );
    }

    await supabase
      .from("digemid_bot_usuarios")
      .update({
        prueba_estado: "activa",
        prueba_inicio: new Date().toISOString(),
        prueba_alertas_enviadas: 0,
      })
      .eq("telegram_chat_id", chatId);

    return await sendMessage(
      chatId,
      "✅ <b>Prueba de IA activada.</b>\n\nLas alertas de DIGEMID ya te llegan aquí automáticamente, con o sin prueba. " +
        `Escribe <code>/consulta</code> seguido de tu pregunta cuando quieras: tienes ${PRUEBA_IA_CONSULTAS_DIA} consultas al día durante ${PRUEBA_IA_DIAS} días.`,
      mainMenu(),
    );
  }

  if (data.startsWith("plan:")) {
    const nivelSolicitado = data.slice(5).toLowerCase();

    if (nivelSolicitado in NIVEL_PRECIOS && nivelSolicitado !== "gratis") {
      return await solicitarPlan(chatId, callbackUserId, nivelSolicitado);
    }

    return;
  }

  if (data === "recarga:comprar") {
    return await solicitarRecarga(chatId, callbackUserId);
  }

  if (data.startsWith("recordatorio:")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ No autorizado.");
    }

    const targetChatId = data.slice("recordatorio:".length);

    const { data: destinatario } = await supabase
      .from("digemid_bot_usuarios")
      .select("nombre, username")
      .eq("telegram_chat_id", targetChatId)
      .maybeSingle();

    const nombreDestino = destinatario?.nombre || (destinatario?.username ? `@${destinatario.username}` : "");
    const saludo = nombreDestino ? `Hola ${escapeHtml(nombreDestino)}` : "Hola";

    await sendMessage(
      targetChatId,
      `👋 ${saludo}, ¡te extrañamos por RegAlert DIGEMID!\n\n` +
        "DIGEMID sigue publicando alertas sanitarias todas las semanas, y no queremos que te pierdas la próxima. " +
        "Tus alertas siguen siendo gratis. Si quieres hacer consultas con IA citando la fuente oficial, elige tu plan aquí mismo:",
      planesKeyboard(),
    );

    return await sendMessage(
      chatId,
      `✅ Recordatorio enviado a <b>${escapeHtml(nombreDestino || targetChatId)}</b>.`,
    );
  }

  if (data.startsWith("pago:confirmar:") || data.startsWith("pago:rechazar:")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ No autorizado.");
    }

    const aprobar = data.startsWith("pago:confirmar:");
    const pagoId = data.split(":")[2];

    const { data: pago, error: pagoError } = await supabase
      .from("digemid_pagos_yape")
      .select("id, chat_id, nivel, monto_esperado, estado")
      .eq("id", pagoId)
      .maybeSingle();

    if (pagoError || !pago) {
      return await sendMessage(chatId, "⚠️ No encontré ese pago (¿ya fue procesado?).");
    }

    if (pago.estado !== "pendiente") {
      return await sendMessage(chatId, `⚠️ Ese pago ya estaba <b>${escapeHtml(pago.estado)}</b>.`);
    }

    // Solo un clic puede sacar el pago de "pendiente": si dos administradores (o
    // un doble toque) llegan a la vez, el segundo no actualiza ninguna fila.
    const { data: tomados, error: tomarError } = await supabase
      .from("digemid_pagos_yape")
      .update({
        estado: aprobar ? "confirmado" : "rechazado",
        confirmado_at: new Date().toISOString(),
        confirmado_por: chatId,
      })
      .eq("id", pagoId)
      .eq("estado", "pendiente")
      .select("id");

    if (tomarError) {
      return await sendMessage(chatId, `⚠️ No pude guardar el cambio, intenta de nuevo: ${escapeHtml(tomarError.message)}`);
    }

    if (!tomados?.length) {
      return await sendMessage(chatId, "⚠️ Ese pago ya fue procesado.");
    }

    // El aviso al cliente no debe impedir que el administrador vea el resultado.
    const avisarCliente = async (texto: string): Promise<string> => {
      try {
        await sendMessage(pago.chat_id, texto);
        return "";
      } catch (error) {
        console.error("AVISO_CLIENTE_ERROR:", error);
        return "\n\n⚠️ No pude avisarle al cliente por Telegram.";
      }
    };

    if (!aprobar) {
      // El próximo /pague corrige este mismo pago, también si se reportó desde la web.
      const { error: retomarError } = await supabase
        .from("digemid_bot_usuarios")
        .update({ pago_pendiente_nivel: pago.nivel })
        .eq("telegram_chat_id", pago.chat_id);
      if (retomarError) console.error("PAGO_RECHAZADO_RETOMAR_ERROR:", retomarError.message);

      const nota = await avisarCliente(
        `⚠️ No pudimos verificar tu pago. Revisa el número de operación en Yape y envíalo con <code>/pague</code>, o ${textoSoporte()}.`,
      );
      return await sendMessage(chatId, `❌ Pago rechazado.${nota}`);
    }

    const poesId = poesIdDeConcepto(pago.nivel);
    // Una recarga no activa nada: su saldo sale de los pagos confirmados.
    const recarga = consultasDeRecarga(pago.nivel);
    const { fechaFin, error } = recarga
      ? { fechaFin: "", error: null }
      : poesId
      ? { fechaFin: "", error: await confirmarPagoPoes(pago.chat_id, poesId) }
      : await activarPlanPagado(pago.chat_id, pago.nivel);

    if (error) {
      // Se devuelve a "pendiente" para que el mismo boton sirva para reintentar.
      const { error: revertirError } = await supabase
        .from("digemid_pagos_yape")
        .update({ estado: "pendiente", confirmado_at: null, confirmado_por: null })
        .eq("id", pagoId);

      return await sendMessage(
        chatId,
        `⚠️ No se activó el pago: ${escapeHtml(error.message)}\n\n` +
          (revertirError && poesId
            ? "Tampoco pude devolverlo a pendiente: revísalo en la tabla de pagos."
            : revertirError
            ? `Actívalo a mano con <code>/activar ${escapeHtml(pago.chat_id)} ${escapeHtml(pago.nivel)} ${DIAS_PLAN} yape</code>.`
            : "El pago sigue pendiente: toca <b>Confirmar pago</b> otra vez."),
      );
    }

    await supabase
      .from("digemid_bot_usuarios")
      .update({ pago_pendiente_nivel: null })
      .eq("telegram_chat_id", pago.chat_id)
      .eq("pago_pendiente_nivel", pago.nivel);

    if (recarga) {
      const nota = await avisarCliente(
        `✅ Pago verificado. Sumamos <b>${recarga} consultas</b> a tu cuenta; se usan solo cuando se te acaba el cupo de tu plan.`,
      );
      return await sendMessage(chatId, `✅ Recarga de ${recarga} consultas confirmada para <code>${escapeHtml(pago.chat_id)}</code>.${nota}`);
    }

    if (poesId) {
      const nota = await avisarCliente("✅ Pago verificado. Estoy preparando la revisión de tu POES; te la mando en cuanto esté lista.");
      return await sendMessage(chatId, `✅ Pago confirmado. La revisión del POES de <code>${escapeHtml(pago.chat_id)}</code> está en cola.${nota}`);
    }

    const nota = await avisarCliente(
      `✅ ¡Tu plan <b>${escapeHtml(pago.nivel)}</b> está activo hasta <b>${escapeHtml(fechaFin)}</b>! Gracias por tu pago.`,
    );

    return await sendMessage(
      chatId,
      `✅ Activado <b>${escapeHtml(pago.nivel)}</b> para <code>${escapeHtml(pago.chat_id)}</code> hasta <b>${escapeHtml(fechaFin)}</b>.${nota}`,
    );
  }

  if (data.startsWith("activar:")) {
    if (!isAdmin(chatId)) {
      return await sendMessage(chatId, "⛔ No autorizado.");
    }

    const [, targetChatId, nivel, diasStr] = data.split(":");
    const dias = parseInt(diasStr, 10);

    if (!targetChatId || !nivel || !Number.isFinite(dias)) {
      return await sendMessage(chatId, "⚠️ Botón inválido, intenta de nuevo con /activar.");
    }

    const { fechaFin, error } = await activarSuscripcion(targetChatId, nivel, dias);

    if (error) {
      return await sendMessage(chatId, `⚠️ Error al activar: ${escapeHtml(error.message)}`);
    }

    return await sendMessage(
      chatId,
      `✅ Activado <b>${escapeHtml(nivel)}</b> para <code>${escapeHtml(targetChatId)}</code> hasta <b>${escapeHtml(fechaFin)}</b>.`,
    );
  }

  if (data === "menu:principal") {
    return await sendMessage(chatId, mainMenuText(), mainMenu());
  }

  if (data === "menu:alertas") {
    return await sendMessage(
      chatId,
      "🚨 <b>Alertas DIGEMID</b>\n\n¿Qué deseas consultar?",
      alertasMenu(),
    );
  }

  if (data === "menu:ayuda") {
    return await sendMessage(chatId, helpText(isAdmin(chatId)), mainMenu());
  }

  if (data === "menu:planes") {
    return await sendMessage(
      chatId,
      `💳 <b>Planes disponibles</b>\n\n${PLANES_TEXTO_CORTO}\n\nToca uno para solicitarlo — te doy el número de Yape al instante.`,
      planesKeyboard(),
    );
  }

  if (data === "cuenta:miperfil") {
    return await enviarMiPerfil(chatId);
  }

  if (data === "cuenta:registrarme_info") {
    return await sendMessage(
      chatId,
      "📝 Escribe:\n<code>/registrarme Tu Nombre Completo</code>\n\nEjemplo:\n<code>/registrarme Juan Pérez</code>",
    );
  }

  if (data === "alertas:ultimas") {
    const rows = await getLatestAlerts(5);

    await sendMessage(
      chatId,
      formatAlertList("🆕 <b>Últimas alertas DIGEMID</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (data === "normativa:ultimas") {
    const rows = await getLatestNormativa(8);

    await sendMessage(
      chatId,
      formatNormativaList("📜 <b>Últimas leyes, reglamentos y decretos</b>", rows),
      mainMenu(),
    );
    return;
  }

  if (data === "alertas:hoy") {
    const rows = await getTodayAlerts();

    await sendMessage(
      chatId,
      formatAlertList("📅 <b>Alertas DIGEMID de hoy</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (data === "alertas:semana") {
    const { rows, total } = await getAlertasSemana(10);

    await sendMessage(
      chatId,
      formatWeekAlertList(rows, total, 10),
      alertasMenu(),
    );
    return;
  }

  if (data === "alertas:recientes") {
    const rows = await getRecentAlerts(10);

    await sendMessage(
      chatId,
      formatRecentAlertList(rows),
      alertasMenu(),
    );
    return;
  }

  if (data === "alertas:mes") {
    const rows = await getMonthAlerts();

    await sendMessage(
      chatId,
      formatAlertList("🗓️ <b>Alertas DIGEMID del mes</b>", rows),
      alertasMenu(),
    );
    return;
  }

  if (data === "alertas:buscar_info") {
    return await sendMessage(
      chatId,
      "🔎 <b>Buscar alerta</b>\n\nEscribe una consulta así:\n\n<code>/buscar retiro</code>\n<code>/buscar producto</code>",
      alertasMenu(),
    );
  }

  if (data === "alertas:numero_info") {
    return await sendMessage(
      chatId,
      "🔢 <b>Consultar por número</b>\n\nEscribe:\n\n<code>/detalle 50-2026</code>",
      alertasMenu(),
    );
  }

  return await sendMessage(
    chatId,
    "No reconocí esa opción.\n\nVuelve al menú principal.",
    mainMenu(),
  );
}

let telegramCommandsRefreshStarted = false;

// Fire-and-forget una sola vez por instancia, pero solo después de autenticar
// la primera entrega del webhook.
function refreshTelegramCommandsOnce(): void {
  if (telegramCommandsRefreshStarted) return;
  telegramCommandsRefreshStarted = true;
  actualizarComandosTelegram().catch((error) =>
    console.error("SET_MY_COMMANDS_ERROR:", error)
  );
}

const telegramWebhookHandler = createTelegramWebhookHandler({
  webhookSecret: TELEGRAM_WEBHOOK_SECRET,
  handleAuthenticatedPost: async (authenticatedRequest) => {
      try {
    if (!SUPABASE_URL || !SUPABASE_SERVICE_ROLE_KEY || !TELEGRAM_BOT_TOKEN) {
      return new Response("Faltan variables de entorno", {
        status: 500,
      });
    }

    refreshTelegramCommandsOnce();

    const update = (await authenticatedRequest.json()) as TelegramUpdate;
    console.log("UPDATE_RECIBIDO:", JSON.stringify(update));
    console.log("TIENE_MESSAGE:", Boolean(update.message));
    console.log("TIENE_CALLBACK:", Boolean(update.callback_query));
    console.log("CALLBACK_DATA:", update.callback_query?.data ?? null);

    const chatId = String(
      update.message?.chat.id ?? update.callback_query?.message?.chat.id ?? "",
    );

    const userId = String(
      update.message?.from?.id ?? update.callback_query?.from?.id ?? "",
    );

    const chatType = String(
      update.message?.chat.type ?? update.callback_query?.message?.chat.type ?? "private",
    );

    if (!chatId) {
      return new Response("Sin chat_id", { status: 200 });
    }

    if (!isAllowed(chatId)) {
      await sendMessage(chatId, "⛔ No tienes acceso autorizado a este bot.");
      return new Response("No autorizado", { status: 200 });
    }

    const { isNew: esUsuarioNuevo } = await upsertUsuario(update, chatId);

    if (update.callback_query) {
      await handleCallback(update);
      return new Response("OK", { status: 200 });
    }

    if (update.message?.voice) {
      if (!isAdmin(chatId)) {
        const nivelVoz = await getNivelUsuario(chatId);
        const limiteSegundos = NIVEL_LIMITE_VOZ_SEGUNDOS[nivelVoz] ?? NIVEL_LIMITE_VOZ_SEGUNDOS.gratis;
        const duracion = update.message.voice.duration ?? 0;

        if (duracion > limiteSegundos) {
          await sendMessage(
            chatId,
            `⚠️ Tu plan <b>${escapeHtml(nivelVoz)}</b> permite notas de voz de hasta ` +
              `<b>${limiteSegundos} segundos</b> (la tuya duró ${duracion}s). ` +
              "Intenta de nuevo más corto, o escribe tu pregunta con /consulta.",
          );
          return new Response("OK", { status: 200 });
        }
      }

      try {
        const transcripcion = await transcribirNotaDeVoz(update.message.voice.file_id);

        if (!transcripcion) {
          await sendMessage(
            chatId,
            "⚠️ No pude transcribir el audio con claridad. Intenta de nuevo hablando despacio, " +
              "o escribe tu pregunta con /consulta.",
          );
          return new Response("OK", { status: 200 });
        }

        // Se muestra la transcripcion antes de responder: si la IA entendio
        // mal el audio, el usuario lo nota de inmediato en vez de recibir
        // una respuesta que no corresponde a lo que pregunto.
        await sendMessage(chatId, `🎙️ Escuché: <i>"${escapeHtml(transcripcion)}"</i>`);
        await handleCommand(chatId, userId, `/consulta ${transcripcion}`, chatType, esUsuarioNuevo);
      } catch (error) {
        console.error("Error transcribiendo nota de voz:", error);
        await sendMessage(
          chatId,
          "⚠️ No pude procesar tu mensaje de voz. Intenta de nuevo o escribe tu pregunta con /consulta.",
        );
      }

      return new Response("OK", { status: 200 });
    }

    if (update.message?.document) {
      const documentoRecibido = update.message.document;
      const esZip = (documentoRecibido.file_name ?? "").toLowerCase().endsWith(".zip") ||
        documentoRecibido.mime_type === "application/zip" || documentoRecibido.mime_type === "application/x-zip-compressed";
      const esPdf = documentoRecibido.mime_type === "application/pdf" ||
        (documentoRecibido.file_name ?? "").toLowerCase().endsWith(".pdf");

      // Carve-out de POES: disponible para CUALQUIER usuario (no solo
      // admin), porque cada quien registra su propio POES. Se revisa ANTES
      // del gate de admin de abajo, que sigue aplicando a todo lo demas
      // (/normapdf, plantillas de revision).
      const { data: poesPendiente } = await supabase
        .from("digemid_poes_pendientes")
        .select("expira_en")
        .eq("chat_id", chatId)
        .maybeSingle();

      if (poesPendiente && new Date(poesPendiente.expira_en).getTime() > Date.now()) {
        await supabase.from("digemid_poes_pendientes").delete().eq("chat_id", chatId);

        if (!esPdf) {
          await sendMessage(chatId, "⚠️ Ese archivo no es un PDF. Mándame tu POES en PDF, o escribe /poes de nuevo.");
          return new Response("OK", { status: 200 });
        }

        await registrarPoesSubido(chatId, documentoRecibido.file_id, documentoRecibido.file_name ?? "");
        return new Response("OK", { status: 200 });
      }

      if (!isAdmin(chatId)) {
        return new Response("OK", { status: 200 });
      }

      if (esPdf) {
        const caption = (update.message.caption ?? "").trim();
        const matchCaption = caption.match(/^\/normapdf\s+(\S+)/i);

        if (matchCaption) {
          return await manejarPdfManual(
            chatId,
            matchCaption[1].trim(),
            documentoRecibido.file_id,
            documentoRecibido.file_name ?? "",
          );
        }

        const { data: pendiente } = await supabase
          .from("digemid_normapdf_pendientes")
          .select("document_key, expira_en")
          .eq("chat_id", chatId)
          .maybeSingle();

        if (pendiente && new Date(pendiente.expira_en).getTime() > Date.now()) {
          await supabase.from("digemid_normapdf_pendientes").delete().eq("chat_id", chatId);
          return await manejarPdfManual(
            chatId,
            pendiente.document_key,
            documentoRecibido.file_id,
            documentoRecibido.file_name ?? "",
          );
        }

        await sendMessage(
          chatId,
          "⚠️ Para subir el PDF de una norma, primero escribe <code>/normapdf DOCUMENT_KEY</code> y después " +
            "mándame el archivo (sin nada más), o adjunta el PDF con <code>/normapdf DOCUMENT_KEY</code> como pie " +
            "de foto (caption).\n\n" +
            "Ejemplo: <code>/normapdf RM-100-2024</code>\n\n" +
            "Usa <code>/normassinpdf</code> para ver qué normas lo necesitan.",
        );
        return new Response("OK", { status: 200 });
      }

      if (esZip) {
        try {
          const bytes = await descargarArchivoTelegram(update.message.document.file_id);
          const entradas = await leerZip(bytes);
          const textos = entradas
            .filter((e) => e.name.toLowerCase().endsWith(".txt"))
            .map((e) => new TextDecoder("utf-8").decode(e.data))
            .filter((t) => esArchivoRevisionRequisitos(t));
          if (!textos.length) {
            await sendMessage(
              chatId,
              "⚠️ El zip no trae archivos de requisitos de RegAlert (.txt con la cabecera REGALERT-REQUISITOS). " +
                "Debe ser el zip que te devolvió ChatGPT con los archivos _REVISADO.",
            );
            return new Response("OK", { status: 200 });
          }
          return await importarRevisionRequisitos(chatId, textos);
        } catch (error) {
          console.error("ZIP_REQUISITOS_ERROR:", error);
          await sendMessage(chatId, `⚠️ No pude leer ese zip: ${escapeHtml(String(error instanceof Error ? error.message : error))}`);
          return new Response("OK", { status: 200 });
        }
      }

      try {
        const bytes = await descargarArchivoTelegram(update.message.document.file_id);
        const contenido = new TextDecoder("utf-8").decode(bytes);
        if (esArchivoRevisionRequisitos(contenido)) {
          return await importarRevisionRequisitos(chatId, [contenido]);
        }
        const resultado = await aplicarRevisionManualNorma(contenido, chatId);

        if (!resultado.ok) {
          await sendMessage(chatId, `⚠️ <b>Sigue observado</b>\n\n${escapeHtml(resultado.mensaje)}`);
        } else if (resultado.pendientes?.length) {
          await sendMessage(
            chatId,
            `⚠️ <b>Revisión aplicada, pero aún hay observaciones</b>\n\n` +
              `Norma: <b>${escapeHtml(resultado.documentKey ?? "")}</b>\n` +
              `Página(s) procesada(s): ${escapeHtml((resultado.paginasRevisadas ?? []).join(", "))}\n\n` +
              resultado.pendientes.map((p) => `• ${escapeHtml(p)}`).join("\n"),
          );
        } else {
          const nextKeyboard = resultado.nextRevision && resultado.normaId
            ? {
              inline_keyboard: [[{
                text: "➡️ Siguiente observación",
                callback_data: `rev:p:${resultado.nextRevision.reason}:${resultado.normaId}:${resultado.nextRevision.pageNumber}`,
              }], [{ text: "📚 Volver a revisión", callback_data: "rev:home" }]],
            }
            : { inline_keyboard: [[{ text: "📚 Volver a revisión", callback_data: "rev:home" }]] };

          await sendMessage(
            chatId,
            `✅ <b>Revisión aceptada por el sistema</b>\n\n` +
              `Norma: <b>${escapeHtml(resultado.documentKey ?? "")}</b>\n` +
              `Página(s): ${escapeHtml((resultado.paginasRevisadas ?? []).join(", "))}\n` +
              `Estado: sin observaciones automáticas pendientes para esta revisión.\n` +
              (resultado.nextRevision
                ? `Siguiente: ${escapeHtml(REVISION_LABELS[resultado.nextRevision.reason])} — pág. ${resultado.nextRevision.pageNumber}.\n\n`
                : "No quedan observaciones automáticas en esta norma.\n\n") +
              `ℹ️ Esto confirma consistencia estructural y registro; la fidelidad final sigue referida al PDF oficial.`,
            nextKeyboard,
          );
        }
      } catch (error) {
        console.error("DOCUMENTO_REVISION_ERROR:", error);
        await sendMessage(
          chatId,
          "⚠️ No pude procesar ese archivo. Verifica que sea la plantilla generada por /normarevisar o /tablarevisar, sin modificar los encabezados de página.",
        );
      }

      return new Response("OK", { status: 200 });
    }

    const text = update.message?.text ?? "/start";
    await handleCommand(chatId, userId, text, chatType, esUsuarioNuevo);

    return new Response("OK", { status: 200 });
      } catch (error) {
        console.error(error);

        return new Response("Error interno", {
          status: 500,
        });
      }
  },
});

serve(telegramWebhookHandler);
