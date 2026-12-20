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
  /** Normas que modifican o derogan a esta (relaciones confirmadas en la base). */
  afectadaPor?: RelacionNorma[];
  /** Normas a las que esta norma modifica o deroga. */
  afecta?: RelacionNorma[];
  /** Temas de los requisitos que se van a revisar, con su cantidad. */
  temas?: { tema: string; n: number }[];
}

export interface RelacionNorma {
  tipo: string; // modifica | deroga | ...
  norma: string; // clave o descripcion de la otra norma
  fragmento?: string | null; // texto que lo sustenta (ej. articulos modificados)
}

/** Que clase de norma es, segun su titulo, para darle a ChatGPT la guia adecuada. */
export function naturalezaNorma(titulo: string): "modificatoria" | "manual" | "reglamento" | "otra" {
  const t = titulo.toLowerCase();
  if (/\bmodific(a|an|ar|ase|acion)/.test(t)) return "modificatoria";
  if (/manual|documento t[eé]cnico|buenas pr[aá]cticas|gu[ií]a|directiva/.test(t)) return "manual";
  if (/reglamento|ley\b|decreto/.test(t)) return "reglamento";
  return "otra";
}

const GUIA_POR_NATURALEZA: Record<string, string[]> = {
  modificatoria: [
    "ESTA ES UNA NORMA MODIFICATORIA: solo importa lo que cambia. Para cada requisito verifica que reproduce el TEXTO NUEVO de",
    "la modificacion (no el texto anterior de la norma original). Indica en MOTIVO a que articulo de la norma original reemplaza.",
    "Si el requisito describe algo que la modificatoria elimino o cambio, usa DESCARTAR o CORREGIR.",
  ],
  manual: [
    "ESTA ES UN MANUAL / DOCUMENTO TECNICO: mezcla obligaciones reales (lenguaje 'debe', 'deberan', 'es obligatorio') con",
    "recomendaciones y explicaciones. Solo las obligaciones son requisitos; las recomendaciones, definiciones y ejemplos van como DESCARTAR.",
    "Cuida que no se mezclen requisitos de distintos tipos de establecimiento (oficina farmaceutica/botica vs farmacia, vs almacen).",
  ],
  reglamento: [
    "ESTA ES UN REGLAMENTO / NORMA GENERAL: cubre varios tipos de establecimiento. Verifica que el requisito aplica a BOTICAS o FARMACIAS",
    "(establecimientos de dispensacion); si el articulo es solo para droguerias, laboratorios o almacenes, usa DESCARTAR.",
    "Fijate en los plazos, porcentajes y cifras: deben coincidir exactamente con el PDF.",
  ],
  otra: [
    "Identifica primero que tipo de documento es y a quien obliga; solo conserva las obligaciones aplicables a boticas o farmacias.",
  ],
};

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
    ...seccionesPorNorma(ctx),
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

function limpiarFragmento(f?: string | null): string {
  return (f ?? "").replace(/\s+/g, " ").trim().slice(0, 240);
}

function seccionesPorNorma(ctx: ContextoNorma): string[] {
  const out: string[] = [];
  const guia = GUIA_POR_NATURALEZA[naturalezaNorma(ctx.titulo)];
  out.push("GUIA ESPECIFICA PARA ESTA NORMA", ...guia, "");

  if (ctx.afectadaPor?.length) {
    out.push("OTRAS NORMAS QUE LA MODIFICAN O DEROGAN (segun mi base; compruebalo si las conoces)");
    for (const r of ctx.afectadaPor.slice(0, 8)) {
      const f = limpiarFragmento(r.fragmento);
      out.push(`- ${r.norma} ${r.tipo}: ${f || "(sin detalle de articulos)"}`);
    }
    out.push(
      "Si un requisito se basa en un articulo que esas normas cambiaron, NO lo apruebes con el texto antiguo: usa CORREGIR indicando",
      "que el texto vigente esta en la norma modificatoria, o DESCARTAR si ya no existe.",
      "",
    );
  }
  if (ctx.afecta?.length) {
    out.push("NORMAS A LAS QUE ESTA MODIFICA O DEROGA");
    for (const r of ctx.afecta.slice(0, 8)) {
      const f = limpiarFragmento(r.fragmento);
      out.push(`- ${r.tipo} ${r.norma}: ${f || "(sin detalle)"}`);
    }
    out.push("");
  }
  if (ctx.temas?.length) {
    out.push("TEMAS QUE CUBREN LOS REQUISITOS A REVISAR");
    out.push(ctx.temas.slice(0, 20).map((t) => `${t.tema} (${t.n})`).join("; "));
    out.push("Revisa tambien si falta algun tema importante de la norma; si lo notas, mencionalo al final de tu respuesta en una linea 'POSIBLE FALTANTE:'.", "");
  }
  return out;
}
