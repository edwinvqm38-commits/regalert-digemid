/** Armado del mensaje de /consulta para Telegram y del texto para audio.
 *
 * Orden fijo: título, respuesta, referencia, normas relacionadas, avisos y
 * confianza. Los avisos salen de señales calculadas por código y cada uno
 * aparece una sola vez. */

import type { ConfianzaRespuesta } from "../_shared/confianza.ts";
import { formatearFecha, nombreNorma, nombrarNormas } from "./nombre_norma.ts";
import { escapeHtml, formatConsultaAnswer } from "./negrita_html.ts";

export type PartesRespuesta = {
  /** Respuesta del modelo, sin avisos de OCR añadidos ni relaciones. */
  cuerpo: string;
  relaciones: string;
  /** Solo si la consulta fue sobre una norma puntual. */
  norma?: { documentKey: string; titulo?: string | null; fecha?: string | null };
  articulo?: string | null;
  paginas: number[];
};

const LIMITE_TELEGRAM = 4000;
const PUNTO: Record<string, string> = { alta: "🟢", media: "🟡", baja: "🔴" };

function sinAcentos(t: string): string {
  return t.normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase();
}

/** El código ya informa OCR y vigencia: se retira el aviso del modelo que solo
 * repite eso. Si añade algo propio (tabla, fórmula, un artículo cambiado), queda. */
function repiteAvisoDelCodigo(aviso: string): boolean {
  const t = sinAcentos(aviso);
  if (/\b(tablas?|formulas?|estructura(da)?|filas?|columnas?)\b/.test(t)) return false;
  if (/\bocr\b|transcripcion|deform/.test(t)) return true;
  return /marcada como|norma (fue |ha sido |esta )?modificada/.test(t) && !/articulo/.test(t);
}

export function separarCuerpo(cuerpo: string): { texto: string; citas: string[]; avisos: string[] } {
  const texto: string[] = [];
  const citas: string[] = [];
  const avisos: string[] = [];
  let enAviso = false;

  for (const linea of cuerpo.split("\n")) {
    const limpia = linea.trim();
    if (!limpia) enAviso = false;
    if (/^(?:<b>)?📌/u.test(limpia)) {
      enAviso = false;
      const cita = limpia.replace(/📌\s*/u, "").replace(/^((?:<b>|\*\*)?)\s*(?:Fuentes?|Referencias?)\s*:?\s*((?:<\/b>|\*\*)?)\s*:?\s*/i,
        (_m, abre, cierra) => (abre && !cierra ? abre : ""));
      if (cita) citas.push(cita);
    } else if (limpia.startsWith("⚠️")) {
      enAviso = true;
      avisos.push(limpia.replace(/^⚠️\s*/, ""));
    } else if (enAviso) {
      avisos[avisos.length - 1] += ` ${limpia}`;
    } else {
      texto.push(linea);
    }
  }
  return {
    texto: texto.join("\n").replace(/\n{3,}/g, "\n\n").trim(),
    citas,
    avisos: avisos.filter((a) => a && !repiteAvisoDelCodigo(a)),
  };
}

const MOTIVO_OCR = "texto obtenido por OCR sin revisión de una persona";

function mayuscula(t: string): string {
  return t.charAt(0).toUpperCase() + t.slice(1);
}

/** Avisos para la persona, sin repetidos, con <b> en la norma. */
export function avisosParaPersona(
  confianza: ConfianzaRespuesta,
  delModelo: string[] = [],
  yaEncabezado = false,
): string[] {
  const vigencia = (confianza.avisos ?? [])
    // Lo que no rige ya abre la respuesta con ⛔.
    .filter((a) => !(yaEncabezado && /: (está derogada|es solo un proyecto)/.test(a)))
    .map((a) => {
      const corte = a.indexOf(": ");
      const detalle = nombrarNormas(a.slice(corte + 2))
        .replace(/^fue modificada; el texto citado puede no ser el actual \((.+)\)\.$/,
          "fue modificada por $1. El texto citado puede no ser el actual.");
      return `<b>${nombreNorma(a.slice(0, corte))}</b> ${detalle}`;
    });
  const texto = confianza.motivos
    .filter((m) => !/^incluye una? (norma|proyecto)/.test(m))
    .filter((m) => !(m.startsWith("vigencia") && vigencia.length))
    .map((m) => m === MOTIVO_OCR
      ? "Texto leído de un <b>documento escaneado</b>, sin revisión de una persona. Compáralo con el PDF oficial."
      : `${mayuscula(m)}.`);
  return [...vigencia, ...delModelo, ...texto];
}

export function bloqueConfianza(c: ConfianzaRespuesta): string {
  const paginas = `${c.paginas} ${c.paginas === 1 ? "página" : "páginas"}`;
  const normas = `${c.normas} ${c.normas === 1 ? "documento" : "documentos"}`;
  return `${PUNTO[c.nivel]} <b>Confianza ${c.nivel}</b>${c.paginas ? ` · ${paginas} de ${normas}` : ""}\n` +
    "<i>Orientativo: no reemplaza la norma oficial ni al Director Técnico. Verifica en el documento citado antes de decidir.</i>";
}

function referencia(p: PartesRespuesta, citas: string[]): string {
  if (p.norma && p.articulo) {
    const paginas = p.paginas.length
      ? `, ${p.paginas.length === 1 ? "pág." : "págs."} ${p.paginas.join(", ")}`
      : "";
    const fecha = p.norma.fecha ? ` (${formatearFecha(p.norma.fecha)})` : "";
    citas = [`<b>${nombreNorma(p.norma.documentKey)}</b>, artículo ${p.articulo}${paginas}${fecha}`];
  }
  if (!citas.length) return "";
  const lineas = citas.map((c) => nombrarNormas(formatearFecha(c)));
  return lineas.length === 1
    ? `📌 <b>Referencia:</b> ${lineas[0]}`
    : `📌 <b>Referencias</b>\n${lineas.map((l) => `• ${l}`).join("\n")}`;
}

/** HTML listo para sendMessage. */
export function mensajeConsulta(p: PartesRespuesta, confianza: ConfianzaRespuesta, pie = ""): string {
  const { texto, citas, avisos } = separarCuerpo(p.cuerpo);
  const nombreOficial = (p.norma?.titulo ?? "").trim();
  const titulo = p.norma
    ? `📖 <b>${nombreNorma(p.norma.documentKey)}${p.articulo ? ` · Artículo ${p.articulo}` : ""}</b>` +
      (nombreOficial
        ? `\n<i>${escapeHtml(nombreOficial.length > 120 ? `${nombreOficial.slice(0, 117).trimEnd()}…` : nombreOficial)}</i>`
        : "")
    : "";
  const lista = avisosParaPersona(confianza, avisos, texto.startsWith("⛔"));
  const bloqueAvisos = lista.length
    ? `⚠️ <b>Ten en cuenta</b>\n${lista.map((a) => `• ${a}`).join("\n")}`
    : "";

  const armar = (cuerpo: string, relaciones: string) =>
    [
      titulo,
      formatConsultaAnswer(nombrarNormas(cuerpo)),
      formatConsultaAnswer(referencia(p, citas)),
      formatConsultaAnswer(relaciones.trim()),
      formatConsultaAnswer(bloqueAvisos),
      bloqueConfianza(confianza),
      pie.trim(),
    ].filter(Boolean).join("\n\n");

  let mensaje = armar(texto, p.relaciones);
  if (mensaje.length > LIMITE_TELEGRAM) mensaje = armar(texto, "");
  // Los avisos nunca se recortan: si aún no cabe, se acorta la respuesta.
  for (let corte = texto.length; mensaje.length > LIMITE_TELEGRAM && corte > 200;) {
    corte -= Math.max(50, mensaje.length - LIMITE_TELEGRAM);
    mensaje = armar(`${texto.slice(0, Math.max(corte, 200)).replace(/<[^>]*$/, "")}…`, "");
  }
  return mensaje;
}

/** Texto para el audio: la vigencia va primero porque el audio se corta. */
export function textoParaAudio(p: PartesRespuesta, confianza: ConfianzaRespuesta): string {
  const { texto } = separarCuerpo(p.cuerpo);
  const vigencia = texto.startsWith("⛔") ? [] : (confianza.avisos ?? []).map((a) => {
    const corte = a.indexOf(": ");
    // Sin la lista de normas entre paréntesis: se escucha mal y ocupa el audio.
    return `${nombreNorma(a.slice(0, corte))} ${a.slice(corte + 2).replace(/\s*\([^)]*\)\.?$/, ".")}`;
  });
  return [...vigencia, nombrarNormas(texto)].join("\n")
    .replace(/<\/?b>|\*\*|^\s*•\s*|⛔\s*/gm, "").trim();
}

// deno-lint-ignore no-explicit-any
type Relacion = Record<string, any>;

const VERBOS: Record<string, [string, string]> = {
  modifica: ["Modifica", "Modificada por"],
  deroga: ["Deroga", "Derogada por"],
  deja_sin_efecto: ["Deja sin efecto", "Dejada sin efecto por"],
  incorpora: ["Incorpora texto a", "Recibe texto incorporado por"],
  prorroga: ["Prorroga", "Prorrogada por"],
  sustituye: ["Sustituye", "Sustituida por"],
  exonera: ["Exonera de aplicar", "Con exoneraciones por"],
};

/** Relaciones para mostrar: sin las rechazadas, sin repetidas, confirmadas primero. */
export function lineasRelaciones(relaciones: Relacion[], norma: Relacion): string[] {
  const vistas = new Map<string, boolean>();
  for (const r of relaciones) {
    if (r.estado === "rechazada") continue;
    const propia = r.norma_origen_id === norma.id;
    const verbo = VERBOS[r.tipo_relacion]?.[propia ? 0 : 1] ??
      `${mayuscula(String(r.tipo_relacion ?? "relacionada").replaceAll("_", " "))}${propia ? " a" : " (por)"}`;
    const otra = propia
      ? r.numero_afectada
        ? nombreNorma([r.tipo_norma_afectada ?? "Norma", r.numero_afectada, r.anio_afectada].filter(Boolean).join("-"))
        : r.descripcion_afectada ?? "otra norma"
      : nombreNorma(r.norma_origen_document_key ?? "otra norma");
    const articulos = r.articulos_afectados ? ` (arts. ${r.articulos_afectados})` : "";
    const linea = `${verbo} <b>${otra}</b>${articulos}`;
    vistas.set(linea, vistas.get(linea) === true || r.estado === "confirmada" || r.estado === "verificada");
  }
  return [...vistas].sort((a, b) => Number(b[1]) - Number(a[1]))
    .map(([linea, confirmada]) => confirmada ? linea : `${linea} — <i>por confirmar</i>`);
}

const MAX_RELACIONES_MENSAJE = 6;

export function relacionesParaMensaje(relaciones: Relacion[], norma: Relacion): string {
  const lineas = lineasRelaciones(relaciones, norma).map((l) => l.replace(/<\/?i>/g, ""));
  if (!lineas.length) return "";
  const resto = lineas.length - MAX_RELACIONES_MENSAJE;
  return [
    "",
    `📚 <b>Normas relacionadas con ${nombreNorma(norma.document_key)}</b>`,
    ...lineas.slice(0, MAX_RELACIONES_MENSAJE).map((l) => `• ${l}`),
    ...(resto > 0 ? [`• y ${resto} más`] : []),
  ].join("\n");
}
