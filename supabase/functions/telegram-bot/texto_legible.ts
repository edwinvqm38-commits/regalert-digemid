/** Presentación legible del texto extraído de una norma.
 *
 * Solo cambia CÓMO se muestra: une líneas cortadas, retira signos sueltos que
 * deja el OCR y restituye el ° de los ordinales. No corrige palabras, cifras ni
 * redacción: eso exige compararlas con el PDF. El reporte ofrece siempre la
 * transcripción original junto a esta versión. */

export type PaginaLegible = {
  text_normalized?: string | null;
  text_raw?: string | null;
  revisado_manual?: boolean | null;
  ocr_used?: boolean | null;
  extraction_method?: string | null;
};

export type Parrafo = { tipo: "titulo" | "texto"; texto: string };

const LARGO_PALABRA_PEGADA = 22;
const UMBRAL_PALABRAS_PEGADAS = 0.03;

export function esOcrSinRevisar(p: PaginaLegible): boolean {
  return p.revisado_manual !== true &&
    (p.ocr_used === true || String(p.extraction_method ?? "").toLowerCase().includes("ocr"));
}

function proporcionPegadas(texto: string): number {
  const palabras = texto.split(/\s+/).filter(Boolean);
  if (!palabras.length) return 0;
  return palabras.filter((p) => p.length > LARGO_PALABRA_PEGADA).length / palabras.length;
}

/** Texto de la página. En algunas normas a dos columnas, text_normalized quedó
 * con palabras pegadas y las columnas mezcladas, mientras text_raw conserva el
 * orden de lectura. Solo en ese caso, y sin revisión manual, se usa text_raw. */
export function textoDePagina(p: PaginaLegible): string {
  const normalizado = p.text_normalized ?? "";
  const crudo = p.text_raw ?? "";
  if (!normalizado.trim()) return crudo;
  if (p.revisado_manual === true || !crudo.trim()) return normalizado;
  const pegadas = proporcionPegadas(normalizado) > UMBRAL_PALABRAS_PEGADAS &&
    proporcionPegadas(crudo) <= UMBRAL_PALABRAS_PEGADAS;
  return pegadas ? crudo : normalizado;
}

const MINUSCULA = "a-záéíóúüñ";

function limpiarLineaOcr(linea: string): string {
  return linea
    // Ordinales: "N* 1161", "Artículo 7*.-", "Artículo 39%.-", "artículo 6” de".
    .replace(/\bN\s?[*”"'](?=\s?\d)/g, "N°")
    .replace(/(art[íi]culo\s+\d{1,3})\s?[*%”"](?=[\s.,;:)-]|$)/gi, "$1°")
    // Dos puntos incrustados entre palabras: "De:la", "de:+la", "y: de".
    .replace(new RegExp(`([${MINUSCULA}]):\\+?(?=[${MINUSCULA}])`, "g"), "$1 ")
    .replace(/(^|\s)(y|de|del|la|el|los|las):(?=\s+\p{L}{2})/giu, "$1$2")
    // Apóstrofos: el castellano no los usa; se conservan en apellidos (D'Onofrio).
    .replace(new RegExp(`([${MINUSCULA}])'(?=[${MINUSCULA}])`, "g"), "$1 ")
    .replace(/(?<!\p{Lu})'|'(?!\p{L})/gu, "")
    // Signos aislados entre espacios o en los bordes de la línea.
    .replace(/(^|\s)[*“”"«»¿_[\]|~^:;.,](?=\s|$)/g, "$1")
    .replace(/^\s*[\]|<>:;,»]+\s*(?=\p{L})/u, "")
    .replace(/\s+[<>|\]]+\s*$/, "")
    .replace(/\s{2,}/g, " ")
    .trim();
}

const RUIDO_DE_PAGINA =
  /^(?:\W*(?:El Peruano|NORMAS LEGALES|\d{6})\W*|(?:Lima, )?(?:lunes|martes|mi[ée]rcoles|jueves|viernes|s[áa]bado|domingo),? \d{1,2} de \p{L}+ de \d{4}\W*)$/iu;
const DIVISION = /^(?:SUB)?(?:CAP[ÍI]TULO|T[ÍI]TULO|SECCI[ÓO]N)\s/;
const INICIO_ARTICULO = /^["“]?Art[íi]culo\s+(?:\d|[ÚUÚúu]nico)/i;
const INICIO_ELEMENTO =
  /^(?:\d{1,2}(?:\.\d{1,2}){0,3}[.)-]|\d{1,2}(?:\.\d{1,2}){1,3}\s|[a-zñ]\)|[-•–]\s|SE RESUELVE|CONSIDERANDO|Que,\s|Reg[íi]strese)/;

const INICIO_ORACION =
  /^(?:El|La|Los|Las|En|Para|Se|Son|Es|Todo|Toda|Todos|Todas|Cada|Cuando|Si|No|Quien|Quienes|Ning[úu]n|Sin|Por|Con)\s/;

function esMayusculas(texto: string): boolean {
  const letras = texto.replace(/[^\p{L}]/gu, "");
  return letras.length > 3 && letras === letras.toUpperCase();
}

/** Une las líneas de un mismo párrafo. Ante la duda conserva el corte. */
function unirLineas(lineas: Array<{ texto: string; trasBlanco: boolean }>): Parrafo[] {
  const anchos = lineas.map((l) => l.texto.length).filter((n) => n > 20).sort((a, b) => a - b);
  const ancho = anchos.length ? anchos[Math.floor(anchos.length * 0.8)] : 0;
  const parrafos: Parrafo[] = [];
  let anterior = "";

  for (const { texto: linea, trasBlanco } of lineas) {
    const tipo = DIVISION.test(linea) || esMayusculas(linea) ? "titulo" : "texto";
    const ultimo = parrafos.at(-1);
    const empiezaMinuscula = new RegExp(`^[${MINUSCULA}]`).test(linea) && !INICIO_ELEMENTO.test(linea);
    const abre = DIVISION.test(linea) || INICIO_ARTICULO.test(linea) && !/\b(?:el|del|al|los)$/i.test(anterior) ||
      INICIO_ELEMENTO.test(linea);
    const terminaIdea = /[.:;]["”]?$/.test(anterior);
    const cortaAntes = anterior.length < ancho * 0.7 && !/,$/.test(anterior);
    // "Artículo 10.- Título" sin punto final, línea en blanco y empieza el texto.
    const trasEncabezado = trasBlanco && !terminaIdea && !/,$/.test(anterior) &&
      INICIO_ARTICULO.test(ultimo?.texto ?? "") && INICIO_ORACION.test(linea);
    const nuevo = !ultimo || abre || trasEncabezado || ultimo.tipo !== tipo ||
      (tipo === "titulo" ? DIVISION.test(ultimo.texto) && ultimo.texto === anterior
        : !empiezaMinuscula && (cortaAntes || terminaIdea && anterior.length < ancho * 0.92));

    if (nuevo) {
      parrafos.push({ tipo, texto: linea });
    } else {
      const palabraCortada = new RegExp(`[${MINUSCULA}]-$`).test(ultimo.texto) && empiezaMinuscula;
      // "554-" + "2022/MINSA" y "http://www." + "minsa.gob.pe" son una sola pieza.
      const pegado = /\d-$/.test(ultimo.texto) && /^\d/.test(linea) || /https?:\/\/\S*[./]$/.test(ultimo.texto);
      ultimo.texto = palabraCortada
        ? ultimo.texto.slice(0, -1) + linea
        : `${ultimo.texto}${pegado ? "" : " "}${linea}`;
    }
    anterior = linea;
  }
  return parrafos;
}

function quitarComillasSinPar(texto: string): string {
  const abre = (texto.match(/“/g) ?? []).length;
  const cierra = (texto.match(/”/g) ?? []).length;
  return abre === cierra ? texto : texto.replace(/[“”]/g, "");
}

export type OpcionesParrafos = {
  /** true si el texto viene de OCR sin revisar: habilita retirar signos sueltos. */
  ocr: boolean;
  /** Artículo consultado, cuando el texto es solo ese artículo. */
  articulo?: string | null;
  /** El número del encabezado salió deformado y se confirmó por los artículos vecinos. */
  numeroRecuperado?: boolean;
};

export function parrafosLegibles(texto: string, opciones: OpcionesParrafos): Parrafo[] {
  const lineas: Array<{ texto: string; trasBlanco: boolean }> = [];
  let trasBlanco = false;
  for (const original of texto.split("\n")) {
    const l = opciones.ocr ? limpiarLineaOcr(original) : original.replace(/\s{2,}/g, " ").trim();
    if (!l || RUIDO_DE_PAGINA.test(l) || opciones.ocr && !/[\p{L}\d]/u.test(l)) {
      trasBlanco = true;
      continue;
    }
    lineas.push({ texto: l, trasBlanco });
    trasBlanco = false;
  }

  if (opciones.articulo && opciones.numeroRecuperado && lineas.length) {
    lineas[0].texto = lineas[0].texto.replace(
      /^\W*(art[íi1]cu[l1i]o)\s+[-–—]?\s?[\dsS]{1,5}\s?[°º*%]?/i,
      `Artículo ${opciones.articulo}°`,
    );
  }

  let parrafos = unirLineas(lineas);
  if (opciones.ocr) parrafos = parrafos.map((p) => ({ ...p, texto: quitarComillasSinPar(p.texto) }));

  // El recorte de un artículo llega hasta el siguiente encabezado "Artículo" y
  // arrastra el título del capítulo que empieza después; ese título no es suyo.
  if (opciones.articulo) {
    const fin = parrafos.findIndex((p, i) =>
      i > 0 && DIVISION.test(p.texto) && parrafos.slice(i).every((q) => q.tipo === "titulo")
    );
    if (fin > 0) parrafos = parrafos.slice(0, fin);
  }
  return parrafos;
}
