/** Estado de vigencia de las normas: etiquetas, avisos y prioridad entre estados.
 *
 * "sin_verificar" es el estado por defecto: ninguna norma se presenta como
 * vigente si no hay una norma oficial que lo sustente. "proyecto" es una
 * resolucion que solo publica un proyecto para comentarios, y no obliga. */

export const ETIQUETAS_ESTADO_VIGENCIA: Record<string, string> = {
  modificada: "MODIFICADA",
  derogada: "DEROGADA / SIN EFECTO",
  derogada_parcialmente: "DEROGADA SOLO EN PARTE",
  suspendida: "SUSPENDIDA",
  proyecto: "PROYECTO, NO ES NORMA OBLIGATORIA",
  sin_verificar: "SIN VERIFICAR",
};

export function etiquetaVigencia(estado: string | null | undefined): string {
  if (!estado) return ETIQUETAS_ESTADO_VIGENCIA.sin_verificar;
  if (estado === "vigente") return "VIGENTE";
  return ETIQUETAS_ESTADO_VIGENCIA[estado] ?? estado.toUpperCase();
}

/** Advertencia para el modelo. null si la norma consta como vigente o si el
 * bloque no es una norma (las alertas no traen estado). */
export function advertenciaVigencia(
  estado: string | null | undefined,
  fuente?: string | null,
): string | null {
  if (!estado || estado === "vigente") return null;
  const por = fuente ? ` Norma que lo establece: ${fuente}.` : "";
  const instrucciones: Record<string, string> = {
    derogada_parcialmente:
      "Solo una parte fue derogada por otra norma; no digas que la norma completa está derogada. " +
      "Tampoco afirmes que el resto sigue vigente sin cambios.",
    proyecto:
      "Es solo un proyecto publicado para recibir comentarios: no obliga. No lo uses como sustento de una obligación.",
    modificada:
      "No afirmes que el texto citado es el vigente. El aviso de modificación se muestra aparte.",
    sin_verificar:
      "No hay una norma oficial registrada que pruebe su estado. No digas que está vigente ni que está derogada: " +
      "di que su vigencia no fue verificada.",
  };
  const instruccion = instrucciones[estado] ??
    "No la presentes como norma vigente sin esa aclaración: dilo explícitamente en tu respuesta.";
  return `⚠️ IMPORTANTE: esta norma está marcada como ${etiquetaVigencia(estado)}. ${instruccion}${por}`;
}

const DETALLE_USUARIO: Record<string, string> = {
  modificada: "fue modificada; el texto citado puede no ser el actual",
  derogada: "está derogada: ya no rige",
  derogada_parcialmente: "fue derogada en parte; comprueba que el artículo citado siga vigente",
  suspendida: "está suspendida",
  proyecto: "es solo un proyecto para comentarios: no obliga",
  sin_verificar: "su vigencia no fue verificada",
};

// deno-lint-ignore no-explicit-any
type Fuente = Record<string, any>;

/** Una linea por norma citada cuyo estado el usuario debe conocer. La calcula el
 * codigo, asi que aparece aunque el modelo olvide decirlo. */
export function avisosVigencia(chunks: Fuente[]): string[] {
  const vistos = new Map<string, string>();
  for (const c of chunks) {
    const detalle = DETALLE_USUARIO[String(c.estado_vigencia ?? "")];
    if (!detalle || !c.document_key || vistos.has(c.document_key)) continue;
    const por = c.vigencia_norma_fuente ? ` (${c.vigencia_norma_fuente})` : "";
    vistos.set(c.document_key, `${c.document_key}: ${detalle}${por}.`);
  }
  return [...vistos.values()];
}

/** Encabezado cuando la respuesta se apoya en algo que no rige. Vacio si no aplica. */
export function encabezadoNoRige(chunks: Fuente[]): string {
  const noRigen = chunks.filter((c) => c.estado_vigencia === "derogada" || c.estado_vigencia === "proyecto");
  return noRigen.length ? `⛔ ${avisosVigencia(noRigen).join(" ")}\n\n` : "";
}

const PRIORIDAD: Record<string, number> = {
  sin_verificar: 0,
  vigente: 0,
  modificada: 1,
  derogada_parcialmente: 2,
  suspendida: 3,
  derogada: 4,
  proyecto: 5,
};

/** Al confirmar una relacion nueva, un cambio menor nunca tapa uno mayor: una
 * norma derogada no vuelve a "modificada". */
export function debeCambiarEstado(actual: string | null | undefined, nuevo: string): boolean {
  return (PRIORIDAD[nuevo] ?? 0) > (PRIORIDAD[actual ?? "sin_verificar"] ?? 0);
}
