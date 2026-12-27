/** Etiqueta de confianza de una respuesta con IA, calculada con CODIGO a partir de
 * las senales de las paginas realmente usadas como fuente (no la decide el modelo).
 *
 * Mide la fidelidad de la TRANSCRIPCION y la VIGENCIA de la fuente; no certifica
 * que la interpretacion de la IA sea juridicamente correcta. El peor caso manda:
 * una sola pagina dudosa baja el nivel de toda la respuesta. */

import { avisosVigencia } from "./vigencia.ts";

export type NivelConfianza = "alta" | "media" | "baja";
export type EstiloConfianza = "html" | "whatsapp";

export type ConfianzaRespuesta = {
  nivel: NivelConfianza;
  motivos: string[];
  paginas: number;
  normas: number;
  /** Aviso de vigencia por norma citada, para mostrarlo al usuario. */
  avisos?: string[];
};

const UMBRAL_BAJA = 0.5;
const UMBRAL_MEDIA = 0.85;
const ORDEN: Record<NivelConfianza, number> = { alta: 0, media: 1, baja: 2 };

// deno-lint-ignore no-explicit-any
type Fuente = Record<string, any>;

export function evaluarConfianza(chunks: Fuente[]): ConfianzaRespuesta {
  if (!chunks.length) {
    return { nivel: "baja", motivos: ["no hay documentos de la base que sustenten la respuesta"], paginas: 0, normas: 0 };
  }

  let nivel: NivelConfianza = "alta";
  const motivos = new Set<string>();
  const subir = (n: NivelConfianza, motivo: string) => {
    if (ORDEN[n] > ORDEN[nivel]) nivel = n;
    motivos.add(motivo);
  };

  for (const c of chunks) {
    const vigencia = c.estado_vigencia as string | null | undefined;
    if (!vigencia || vigencia === "sin_verificar") {
      subir("media", "vigencia de alguna norma sin verificar");
    } else if (vigencia === "derogada" || vigencia === "suspendida") {
      subir("baja", `incluye una norma ${vigencia === "derogada" ? "derogada" : "suspendida"}`);
    } else if (vigencia === "proyecto") {
      subir("baja", "incluye un proyecto que no es norma obligatoria");
    } else if (vigencia !== "vigente") {
      subir("media", "incluye una norma con modificaciones o derogación parcial");
    }

    if (c.revisado_manual) continue;

    const ocr = c.ocr_used === true || String(c.extraction_method ?? "").toLowerCase().includes("ocr");
    const calidad = typeof c.quality_score === "number" ? c.quality_score : null;
    if (calidad !== null && calidad < UMBRAL_BAJA) subir("baja", "páginas con transcripción de baja calidad sin revisar");
    else if (calidad !== null && calidad < UMBRAL_MEDIA) subir("media", "páginas con transcripción de calidad media sin revisar");
    else if (calidad === null) subir("media", "calidad de la transcripción no medida");
    if (ocr) subir("media", "texto obtenido por OCR sin revisión de una persona");
    if (c.has_tables) subir("media", "incluye tablas aplanadas");
    if (c.posible_formula) subir("media", "incluye posibles fórmulas");
  }

  return {
    nivel,
    motivos: [...motivos],
    paginas: new Set(chunks.map((c) => `${c.document_key}#${c.page_number}`)).size,
    normas: new Set(chunks.map((c) => c.document_key)).size,
    avisos: avisosVigencia(chunks),
  };
}

const ETIQUETA: Record<NivelConfianza, string> = {
  alta: "🟢 ALTA",
  media: "🟡 MEDIA",
  baja: "🔴 BAJA",
};

/** Texto fijo para anexar a la respuesta. `html` para Telegram, `whatsapp` para WhatsApp. */
export function textoConfianza(c: ConfianzaRespuesta, estilo: EstiloConfianza = "html"): string {
  const b = (t: string) => (estilo === "html" ? `<b>${t}</b>` : `*${t}*`);
  const motivos = c.motivos.length
    ? `Motivos: ${c.motivos.join("; ")}.`
    : "Páginas con transcripción de calidad alta y normas vigentes.";
  const alcance = c.paginas
    ? `Basada en ${c.paginas} página(s) de ${c.normas} norma(s) de la base.`
    : "";
  return [
    "",
    `📊 ${b("Confianza de las fuentes")}: ${b(ETIQUETA[c.nivel])}. ${alcance}`.trim(),
    motivos,
    ...(c.avisos?.length ? [`📜 ${b("Vigencia")}: ${c.avisos.join(" ")}`] : []),
    "⚖️ Es orientativo: mide la fidelidad del texto y la vigencia, no garantiza la interpretación. " +
    "No reemplaza la norma oficial ni la asesoría del Director Técnico; verifica en el documento citado antes de decidir.",
  ].join("\n");
}
