// Arma el manual corregido en Word, en el propio navegador: el texto del manual con
// los cambios aceptados resaltados, el registro de cambios y lo que se hace a mano.

const xml = (t) =>
  String(t ?? "").replace(/[^\t\n\r\u0020-\uD7FF\uE000-\uFFFD\u{10000}-\u{10FFFF}]/gu, "").replace(/[&<>"]/g, (c) => `&#${c.charCodeAt(0)};`);
const tramo = (texto, rasgos = "") => `<w:r>${rasgos && `<w:rPr>${rasgos}</w:rPr>`}<w:t xml:space="preserve">${xml(texto)}</w:t></w:r>`;
const parrafo = (contenido, estilo = "", otros = "") =>
  `<w:p><w:pPr>${estilo && `<w:pStyle w:val="${estilo}"/>`}${otros}</w:pPr>${contenido}</w:p>`;
const NEGRITA = "<w:b/>";
const CAMBIO = '<w:shd w:val="clear" w:color="auto" w:fill="CDEFD9"/>';
const SUAVE = '<w:color w:val="5A6280"/>';
const SALTO = '<w:p><w:r><w:br w:type="page"/></w:r></w:p>';

function tabla(anchos, titulos, filas) {
  const celda = (texto, i, cabeza) =>
    `<w:tc><w:tcPr><w:tcW w:w="${anchos[i]}" w:type="dxa"/>${cabeza ? '<w:shd w:val="clear" w:color="auto" w:fill="E6EAFF"/>' : ""}</w:tcPr>${
      String(texto || " ").split("\n").map((l) => parrafo(tramo(l, (cabeza ? NEGRITA : "") + '<w:sz w:val="18"/>'))).join("")
    }</w:tc>`;
  const borde = ["top", "left", "bottom", "right", "insideH", "insideV"].map((b) => `<w:${b} w:val="single" w:sz="4" w:color="B8BFD9"/>`).join("");
  return `<w:tbl><w:tblPr><w:tblW w:w="${anchos.reduce((a, b) => a + b)}" w:type="dxa"/><w:tblBorders>${borde}</w:tblBorders><w:tblLayout w:type="fixed"/><w:tblCellMar><w:left w:w="90" w:type="dxa"/><w:right w:w="90" w:type="dxa"/></w:tblCellMar></w:tblPr><w:tblGrid>${
    anchos.map((a) => `<w:gridCol w:w="${a}"/>`).join("")
  }</w:tblGrid><w:tr><w:trPr><w:tblHeader/></w:trPr>${titulos.map((t, i) => celda(t, i, true)).join("")}</w:tr>${
    filas.map((f) => `<w:tr>${f.map((t, i) => celda(t, i)).join("")}</w:tr>`).join("")
  }</w:tbl>${parrafo("")}`;
}

/** Los informes antiguos guardaban cortadas las frases largas. */
const CORTADO = /(…|\.\.\.)\s*$/;

/** El fragmento tal como está en la página, aunque cambien los espacios o saltos de línea. */
export function patronDe(fragmento, banderas = "gi") {
  const palabras = (fragmento ?? "").replace(CORTADO, "").trim().split(/\s+/).filter(Boolean).map((p) => p.replace(/[.*+?^${}()|[\]\\]/g, "\\$&"));
  return palabras.length > 1 ? new RegExp(palabras.join("\\s+"), banderas) : null;
}

/** Reparte los textos aceptados: los que reemplazan algo hallado y los que se agregan al final de una página. */
export function aplicarCambios(paginas, observaciones) {
  // Cada página es una lista de trozos; los cambiados no se vuelven a tocar.
  const hojas = paginas.map((texto) => [{ texto }]);
  const agregados = new Map();
  const donde = new Map();
  const conTexto = observaciones.filter((o) => o.texto_aplicado && o.estado !== "no_aplica" && o.estado !== "pendiente");
  for (const o of conTexto) {
    // De una frase cortada no se sabe dónde termina: no se borra nada y el texto nuevo va al final.
    const cortada = CORTADO.test(o.texto_actual ?? "");
    const patron = cortada ? null : patronDe(o.texto_actual);
    // La misma frase puede estar en otro procedimiento: solo se cambia en la página de la observación.
    const conFrase = patron
      ? hojas.flatMap((trozos, n) => trozos.some((t) => !t.cambio && t.texto.search(patron) >= 0) ? [n + 1] : [])
      : [];
    const pagina = conFrase.find((n) => !o.pagina || (n >= o.pagina && n <= Math.max(o.pagina, o.pagina_fin ?? 0)));
    if (pagina) {
      hojas[pagina - 1] = hojas[pagina - 1].flatMap((t) => {
        if (t.cambio) return [t];
        const partes = [];
        let desde = 0;
        for (const m of t.texto.matchAll(patron)) {
          partes.push({ texto: t.texto.slice(desde, m.index) }, { texto: o.texto_aplicado, cambio: true });
          desde = m.index + m[0].length;
        }
        return [...partes, { texto: t.texto.slice(desde) }].filter((x) => x.texto);
      });
      const otras = conFrase.filter((n) => n !== pagina);
      donde.set(o.i, `Reemplazado en la página ${pagina}` +
        (otras.length ? `. La misma frase sigue en ${otras.length === 1 ? "la página" : "las páginas"} ${otras.join(", ")}: revisa si también cambia` : ""));
    } else {
      const n = Math.min(Math.max(o.pagina_fin ?? o.pagina ?? 1, 1), paginas.length);
      agregados.set(n, [...(agregados.get(n) ?? []), o]);
      donde.set(o.i, cortada ? `Al final de la página ${n}. Quita tú la frase anterior` : o.texto_actual ? `No se halló el texto original: va al final de la página ${n}` : `Agregado al final de la página ${n}`);
    }
  }
  return { hojas, agregados, donde, conTexto };
}

function paginaCorregida(trozos, nuevos, n) {
  const lineas = [[]];
  for (const { texto, cambio } of trozos) {
    texto.split(/\r?\n/).forEach((linea, i) => {
      if (i) lineas.push([]);
      if (linea) lineas.at(-1).push(tramo(linea, cambio ? CAMBIO : ""));
    });
  }
  return parrafo(tramo(`Página ${n} del manual original`, SUAVE + '<w:sz w:val="16"/>'), "", "<w:keepNext/>") +
    lineas.filter((l, i) => l.length || lineas[i - 1]?.length).map((l) => parrafo(l.join(""))).join("") +
    nuevos.map((o) => o.texto_aplicado.split("\n").map((l) => parrafo(tramo(l, CAMBIO))).join("")).join("");
}

const ESTADO = { pendiente: "Pendiente", por_confirmar: "Por confirmar", levantada: "Levantada", no_aplica: "No aplica" };

export function documentoXml({ nombre, perfil, observaciones, sustentos, paginas, hoy }) {
  const { hojas, agregados, donde, conTexto } = aplicarCambios(paginas, observaciones);
  // Igual que el avance: cuenta lo respaldado por la norma y, si no hay, todo lo demás.
  const conRespaldo = observaciones.some((o) => o.respaldada);
  const abiertas = observaciones.filter((o) => (o.respaldada || !conRespaldo) && ["pendiente", "por_confirmar"].includes(o.estado)).length;
  const archivos = (i) => sustentos.filter((s) => s.observacion === i).map((s) => s.nombre).join("\n");
  const datos = [
    ["Establecimiento", perfil.botica], ["RUC", perfil.ruc], ["Dirección", [perfil.direccion, perfil.distrito].filter(Boolean).join(", ")],
    ["Director Técnico", [perfil.director_tecnico, perfil.colegiatura && `CQFP ${perfil.colegiatura}`].filter(Boolean).join(", ")], ["Fecha", hoy],
  ].filter(([, v]) => v);
  const lugar = (o) => [o.procedimiento, o.pagina && `página ${o.pagina}`].filter(Boolean).join(", ");
  const manuales = observaciones.filter((o) => o.estado !== "no_aplica" && o.evidencia.length && (o.respaldada || !conRespaldo || o.estado !== "pendiente"));
  const cuerpo = parrafo(tramo(nombre), "Title") +
    parrafo(tramo(abiertas ? `Borrador: ${abiertas === 1 ? "falta 1 observación" : `faltan ${abiertas} observaciones`} por cerrar` : "Versión con todas las observaciones cerradas", NEGRITA)) +
    datos.map(([t, v]) => parrafo(tramo(`${t}: `, NEGRITA) + tramo(v))).join("") +
    parrafo(tramo("Este archivo contiene el texto de tu PDF, sin sus tablas, imágenes ni diseño. ") + tramo("Lo resaltado en verde", CAMBIO) +
      tramo(" es lo que cambió. Úsalo para actualizar tu manual original. El Director Técnico debe revisar y firmar la versión final.")) +
    parrafo(tramo("Revisado por: ______________________________    Fecha: ____________")) + SALTO +
    parrafo(tramo("1. Manual con los cambios"), "Heading1") +
    hojas.map((t, i) => paginaCorregida(t, agregados.get(i + 1) ?? [], i + 1)).join("") + SALTO +
    parrafo(tramo("2. Registro de cambios"), "Heading1") +
    (conTexto.length
      ? tabla([1900, 2500, 2900, 1700], ["Dónde", "Decía", "Ahora dice", "Norma y estado"],
        conTexto.map((o) => [`${lugar(o)}\n${donde.get(o.i)}`, o.texto_actual || "No estaba en el manual", o.texto_aplicado, [o.norma, ESTADO[o.estado]].filter(Boolean).join("\n")]))
      : parrafo(tramo("Todavía no aceptaste ningún texto."))) +
    parrafo(tramo("3. Lo que se hace en la botica"), "Heading1") +
    (manuales.length
      ? tabla([1700, 3000, 2600, 1700], ["Dónde", "Qué hacer", "Evidencia que debes tener", "Tu sustento"],
        manuales.map((o) => [`${lugar(o)}\n${ESTADO[o.estado]}`, o.accion || o.descripcion, o.evidencia.map((e) => `• ${e}`).join("\n"), archivos(o.i) || "Sin archivo"]))
      : parrafo(tramo("No hay evidencias por reunir.")));
  return `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:body>${cuerpo}<w:sectPr><w:pgSz w:w="11906" w:h="16838"/><w:pgMar w:top="1300" w:right="1450" w:bottom="1300" w:left="1450" w:header="700" w:footer="700" w:gutter="0"/></w:sectPr></w:body></w:document>`;
}

const estilo = (id, nombre, tam, antes) =>
  `<w:style w:type="paragraph" w:styleId="${id}"><w:name w:val="${nombre}"/><w:basedOn w:val="Normal"/><w:pPr><w:keepNext/><w:spacing w:before="${antes}" w:after="160"/>${id === "Heading1" ? '<w:outlineLvl w:val="0"/>' : ""}</w:pPr><w:rPr><w:b/><w:color w:val="101C74"/><w:sz w:val="${tam}"/></w:rPr></w:style>`;
const PARTES = {
  "[Content_Types].xml": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types"><Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/><Default Extension="xml" ContentType="application/xml"/><Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/><Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/></Types>',
  "_rels/.rels": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>',
  "word/_rels/document.xml.rels": '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/></Relationships>',
  "word/styles.xml": `<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"><w:docDefaults><w:rPrDefault><w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/><w:sz w:val="21"/><w:lang w:val="es-PE"/></w:rPr></w:rPrDefault><w:pPrDefault><w:pPr><w:spacing w:after="80"/></w:pPr></w:pPrDefault></w:docDefaults><w:style w:type="paragraph" w:default="1" w:styleId="Normal"><w:name w:val="Normal"/></w:style>${estilo("Title", "Title", 40, 0)}${estilo("Heading1", "heading 1", 30, 320)}</w:styles>`,
};

const TABLA_CRC = Uint32Array.from({ length: 256 }, (_, n) => {
  for (let k = 0; k < 8; k++) n = n & 1 ? 0xedb88320 ^ (n >>> 1) : n >>> 1;
  return n;
});
function crc32(bytes) {
  let c = ~0;
  for (const b of bytes) c = TABLA_CRC[(c ^ b) & 255] ^ (c >>> 8);
  return ~c >>> 0;
}

/** ZIP sin compresión: un .docx es eso, y evita traer una librería. */
function zip(partes) {
  const texto = new TextEncoder();
  const trozos = [];
  const indice = [];
  let posicion = 0;
  const numeros = (...pares) => {
    const v = new DataView(new ArrayBuffer(pares.reduce((n, [largo]) => n + largo, 0)));
    let en = 0;
    for (const [largo, valor] of pares) {
      largo === 2 ? v.setUint16(en, valor, true) : v.setUint32(en, valor, true);
      en += largo;
    }
    return new Uint8Array(v.buffer);
  };
  for (const [nombre, contenido] of Object.entries(partes)) {
    const n = texto.encode(nombre);
    const datos = texto.encode(contenido);
    // Versión, nombres en UTF-8, sin compresión, hora 0 y 1 de enero de 1980.
    const comun = [[2, 20], [2, 0x800], [2, 0], [2, 0], [2, 33], [4, crc32(datos)], [4, datos.length], [4, datos.length], [2, n.length], [2, 0]];
    indice.push(numeros([4, 0x02014b50], [2, 20], ...comun, [2, 0], [2, 0], [2, 0], [4, 0], [4, posicion]), n);
    const cabeza = numeros([4, 0x04034b50], ...comun);
    trozos.push(cabeza, n, datos);
    posicion += cabeza.length + n.length + datos.length;
  }
  const largo = indice.reduce((s, p) => s + p.length, 0);
  const total = indice.length / 2;
  const fin = numeros([4, 0x06054b50], [2, 0], [2, 0], [2, total], [2, total], [4, largo], [4, posicion], [2, 0]);
  return new Blob([...trozos, ...indice, fin], { type: "application/vnd.openxmlformats-officedocument.wordprocessingml.document" });
}

export const manualEnWord = (datos) => zip({ ...PARTES, "word/document.xml": documentoXml(datos) });
