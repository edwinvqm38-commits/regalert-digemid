/**
 * Revision de requisitos de POES con ChatGPT: exportar borradores a un TXT,
 * y leer de vuelta el TXT con los veredictos. Modulo puro (sin red ni base de
 * datos) para poder probarlo. ChatGPT solo PROPONE; quien valida es una persona.
 */

export const MARCA_ARCHIVO = "REGALERT-REQUISITOS v1";
export const REQUISITOS_POR_ARCHIVO = 40;

export type Veredicto = "OK" | "CORREGIR" | "DESCARTAR";

export interface RequisitoExportable {
  id: string;
  tema: string;
  requisito: string;
  norma_ref: string;
  articulo?: string | null;
  pagina_norma: number;
  cita: string;
}

export interface RevisionRequisito {
  id: string;
  veredicto: Veredicto;
  requisitoCorregido: string | null;
  motivo: string;
}

const UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";

const INSTRUCCIONES = [
  "INSTRUCCIONES PARA CHATGPT (lee todo antes de responder):",
  "Adjunta tambien el PDF de la norma. Revisa cada requisito de abajo contra el articulo y la cita textual.",
  "Para cada bloque escribe en VEREDICTO una sola palabra:",
  "- OK: el requisito refleja fielmente la cita y aplica a una botica o farmacia (establecimiento farmaceutico).",
  "- CORREGIR: la idea es util pero esta mal redactada o imprecisa. Escribe en REQUISITO_CORREGIDO el texto correcto,",
  "  usando SOLO lo que dice la norma (no agregues obligaciones, plazos ni numeros que no esten en el texto).",
  "- DESCARTAR: no es una obligacion, es una definicion, o no aplica a una botica/farmacia.",
  "En MOTIVO explica en una linea por que. Si tienes dudas, usa CORREGIR o DESCARTAR, nunca OK.",
  "NO cambies los encabezados '=== REQ ... ===' ni los identificadores.",
  "Devuelveme el MISMO archivo completo, con VEREDICTO, REQUISITO_CORREGIDO y MOTIVO llenados, como texto plano.",
];

/** Parte la lista en archivos de hasta REQUISITOS_POR_ARCHIVO requisitos. */
export function dividirEnArchivos<T>(items: T[], porArchivo = REQUISITOS_POR_ARCHIVO): T[][] {
  const partes: T[][] = [];
  for (let i = 0; i < items.length; i += porArchivo) partes.push(items.slice(i, i + porArchivo));
  return partes;
}

export function construirArchivoExportacion(
  normaRef: string,
  requisitos: RequisitoExportable[],
  parte: number,
  totalPartes: number,
): string {
  const bloques = requisitos.map((r) =>
    [
      `=== REQ ${r.id} ===`,
      `TEMA: ${r.tema}`,
      `REQUISITO: ${r.requisito}`,
      `NORMA: ${r.norma_ref}${r.articulo ? " · " + r.articulo : ""} · pág. ${r.pagina_norma}`,
      `CITA: ${r.cita}`,
      "VEREDICTO:",
      "REQUISITO_CORREGIDO:",
      "MOTIVO:",
      "",
    ].join("\n")
  );
  return [
    MARCA_ARCHIVO,
    `NORMA: ${normaRef}`,
    `PARTE: ${parte} de ${totalPartes}`,
    "",
    ...INSTRUCCIONES,
    "",
    ...bloques,
  ].join("\n");
}

export function esArchivoRevisionRequisitos(texto: string): boolean {
  return texto.slice(0, 400).includes("REGALERT-REQUISITOS");
}

function normalizarVeredicto(valor: string): Veredicto | null {
  const v = valor.trim().toUpperCase().replace(/[^A-ZÁÉÍÓÚ]/g, "");
  if (v === "OK" || v === "APROBADO" || v === "VALIDO") return "OK";
  if (v === "CORREGIR" || v === "CORREGIDO") return "CORREGIR";
  if (v === "DESCARTAR" || v === "DESCARTADO") return "DESCARTAR";
  return null;
}

/**
 * Lee el archivo devuelto. Devuelve las revisiones validas y los problemas
 * (bloques sin veredicto reconocible, CORREGIR sin texto) para avisar a la persona.
 */
export function parsearRevisionRequisitos(texto: string): {
  revisiones: RevisionRequisito[];
  problemas: string[];
} {
  const revisiones: RevisionRequisito[] = [];
  const problemas: string[] = [];
  const partes = texto.replace(/\r\n/g, "\n").split(new RegExp(`^=== REQ (${UUID}) ===\\s*$`, "mi"));
  // partes = [preambulo, id1, cuerpo1, id2, cuerpo2, ...]
  for (let i = 1; i < partes.length; i += 2) {
    const id = partes[i].toLowerCase();
    const cuerpo = partes[i + 1] ?? "";
    const campos: Record<string, string> = {};
    let actual: string | null = null;
    for (const linea of cuerpo.split("\n")) {
      const m = linea.match(/^(TEMA|REQUISITO_CORREGIDO|REQUISITO|NORMA|CITA|VEREDICTO|MOTIVO)\s*:\s?(.*)$/i);
      if (m) {
        actual = m[1].toUpperCase();
        campos[actual] = m[2];
      } else if (actual) {
        campos[actual] += "\n" + linea;
      }
    }
    const veredicto = normalizarVeredicto((campos["VEREDICTO"] ?? "").split("\n")[0]);
    const corregido = (campos["REQUISITO_CORREGIDO"] ?? "").trim();
    const motivo = (campos["MOTIVO"] ?? "").trim().replace(/\s+/g, " ");
    if (!veredicto) {
      problemas.push(`${id.slice(0, 8)}: sin veredicto reconocible (OK, CORREGIR o DESCARTAR).`);
      continue;
    }
    if (veredicto === "CORREGIR" && corregido.length < 15) {
      problemas.push(`${id.slice(0, 8)}: CORREGIR sin texto en REQUISITO_CORREGIDO.`);
      continue;
    }
    revisiones.push({
      id,
      veredicto,
      requisitoCorregido: veredicto === "CORREGIR" ? corregido : null,
      motivo,
    });
  }
  return { revisiones, problemas };
}

/** Marca que se guarda en validado_por mientras el requisito sigue en borrador. */
export function marcaPropuesta(v: Veredicto): string {
  return `chatgpt:${v.toLowerCase()}`;
}

export function etiquetaPropuesta(validadoPor: string | null | undefined): string | null {
  switch (validadoPor) {
    case "chatgpt:ok":
      return "🤖 ChatGPT propone: ✅ OK";
    case "chatgpt:corregir":
      return "🤖 ChatGPT lo corrigió (revisa el texto)";
    case "chatgpt:descartar":
      return "🤖 ChatGPT propone: ❌ descartar";
    default:
      return null;
  }
}
