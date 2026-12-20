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

export interface ContextoNorma {
  documentKey: string;
  titulo: string;
  tipo?: string | null;
  fechaPublicacion?: string | null;
  estadoVigencia?: string | null;
  entidad?: string | null;
}

/** Prompt listo para pegar en ChatGPT, con el contexto de la norma que va a revisar. */
export function construirPromptNorma(ctx: ContextoNorma, totalRequisitos: number, totalPartes: number): string {
  const vig = (ctx.estadoVigencia ?? "").toLowerCase();
  const avisoVigencia = vig === "modificada"
    ? "OJO: esta norma figura como MODIFICADA. Si un articulo del PDF aparece modificado o derogado por otra norma que conozcas, " +
      "dilo en MOTIVO y usa CORREGIR o DESCARTAR; no lo apruebes como OK."
    : vig === "derogada" || vig === "suspendida"
    ? `OJO: esta norma figura como ${vig.toUpperCase()}. Todo requisito de ella debe ir como DESCARTAR, indicando eso en MOTIVO.`
    : "La base la registra como vigente, pero comprueba en el PDF que el articulo citado no tenga una nota de modificacion o derogacion.";

  return [
    `PROMPT PARA CHATGPT — Revision de requisitos de ${ctx.documentKey}`,
    "",
    "CONTEXTO",
    "Soy el responsable tecnico de una botica/farmacia en Peru. Mantengo una matriz de requisitos normativos que luego se usa para",
    "revisar los POES (procedimientos operativos) de boticas. Una IA genero BORRADORES de esos requisitos a partir del texto de la norma.",
    "Tu trabajo es verificarlos contra el PDF oficial. Es un tema legal: la exactitud es mas importante que la rapidez.",
    "",
    "NORMA QUE VAS A REVISAR",
    `- Clave: ${ctx.documentKey}`,
    `- Titulo: ${ctx.titulo}`,
    ctx.tipo ? `- Tipo: ${ctx.tipo}` : "",
    ctx.entidad ? `- Entidad emisora: ${ctx.entidad}` : "",
    ctx.fechaPublicacion ? `- Fecha de publicacion: ${ctx.fechaPublicacion}` : "",
    `- Estado de vigencia en mi base: ${ctx.estadoVigencia ?? "sin dato"}`,
    `- ${avisoVigencia}`,
    "",
    "ARCHIVOS QUE TE ADJUNTO",
    "1) El PDF oficial de la norma (fuente de verdad).",
    `2) ${totalPartes} archivo(s) TXT con ${totalRequisitos} requisitos en total. Cada requisito trae: TEMA, REQUISITO, NORMA/articulo/pagina y CITA textual.`,
    "",
    "QUE DEBES HACER, requisito por requisito",
    "a) Busca en el PDF la CITA y el articulo indicado. Si la cita no aparece literal o el articulo no corresponde, el veredicto NO puede ser OK.",
    "b) Decide el VEREDICTO con una sola palabra:",
    "   - OK: el requisito dice lo mismo que la cita y aplica a una botica o farmacia (establecimiento farmaceutico).",
    "   - CORREGIR: la idea sirve pero esta mal redactada, incompleta o imprecisa. Escribe el texto correcto en REQUISITO_CORREGIDO,",
    "     usando SOLO lo que dice la norma. No agregues obligaciones, plazos, cifras ni articulos que no esten en el PDF.",
    "   - DESCARTAR: es una definicion, un titulo, algo informativo, no es una obligacion, o no aplica a una botica/farmacia",
    "     (por ejemplo, solo aplica a laboratorios, droguerias o hospitales).",
    "c) En MOTIVO escribe una linea: por que, y el numero de articulo o pagina del PDF donde lo comprobaste.",
    "d) Ante cualquier duda: CORREGIR o DESCARTAR, nunca OK. Prefiero que me marques de mas a que apruebes algo dudoso.",
    "",
    "COMO RESPONDER",
    "- Devuelve el MISMO archivo completo, en texto plano, con VEREDICTO, REQUISITO_CORREGIDO y MOTIVO llenados.",
    "- NO cambies, borres ni reordenes los encabezados '=== REQ <id> ===' ni los identificadores.",
    "- No resumas ni omitas requisitos: responde todos los bloques del archivo.",
    "- Si el archivo es muy largo para una sola respuesta, dime cuantos bloques llevas y continua cuando te escriba 'sigue'.",
    "- No agregues comentarios fuera de los bloques.",
    "",
    "Cuando termines, copiare tu respuesta en un archivo .txt y la subire al bot de Telegram, que la leera automaticamente.",
    "Una persona confirmara el resultado final; tus veredictos son propuestas, no decisiones.",
  ].filter((l) => l !== "").join("\n");
}
