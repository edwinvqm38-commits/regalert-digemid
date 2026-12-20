/**
 * ZIP minimo sin dependencias: crea (comprimido con deflate) y lee zips simples.
 * Pensado para paquetes de archivos de texto de /requisitosexportar.
 */

export interface ArchivoZip {
  name: string;
  data: Uint8Array;
}

const TABLA_CRC = (() => {
  const t = new Uint32Array(256);
  for (let n = 0; n < 256; n++) {
    let c = n;
    for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1;
    t[n] = c >>> 0;
  }
  return t;
})();

export function crc32(data: Uint8Array): number {
  let c = 0xFFFFFFFF;
  for (let i = 0; i < data.length; i++) c = TABLA_CRC[(c ^ data[i]) & 0xFF] ^ (c >>> 8);
  return (c ^ 0xFFFFFFFF) >>> 0;
}

async function flujo(data: Uint8Array, transformador: CompressionStream | DecompressionStream): Promise<Uint8Array> {
  const escritor = transformador.writable.getWriter();
  const escritura = escritor.write(data as unknown as BufferSource).then(() => escritor.close());
  const lectura = new Response(transformador.readable).arrayBuffer();
  const [, salida] = await Promise.all([escritura, lectura]);
  return new Uint8Array(salida);
}

const enc = new TextEncoder();

export async function crearZip(archivos: ArchivoZip[]): Promise<Uint8Array> {
  const partes: Uint8Array[] = [];
  const central: Uint8Array[] = [];
  let offset = 0;

  for (const a of archivos) {
    const nombre = enc.encode(a.name);
    const crc = crc32(a.data);
    const comprimido = await flujo(a.data, new CompressionStream("deflate-raw"));
    const usar = comprimido.length < a.data.length;
    const cuerpo = usar ? comprimido : a.data;
    const metodo = usar ? 8 : 0;

    const local = new DataView(new ArrayBuffer(30));
    local.setUint32(0, 0x04034b50, true);
    local.setUint16(4, 20, true);
    local.setUint16(6, 0x0800, true); // nombres en UTF-8
    local.setUint16(8, metodo, true);
    local.setUint32(14, crc, true);
    local.setUint32(18, cuerpo.length, true);
    local.setUint32(22, a.data.length, true);
    local.setUint16(26, nombre.length, true);
    partes.push(new Uint8Array(local.buffer), nombre, cuerpo);

    const cd = new DataView(new ArrayBuffer(46));
    cd.setUint32(0, 0x02014b50, true);
    cd.setUint16(4, 20, true);
    cd.setUint16(6, 20, true);
    cd.setUint16(8, 0x0800, true);
    cd.setUint16(10, metodo, true);
    cd.setUint32(16, crc, true);
    cd.setUint32(20, cuerpo.length, true);
    cd.setUint32(24, a.data.length, true);
    cd.setUint16(28, nombre.length, true);
    cd.setUint32(42, offset, true);
    central.push(new Uint8Array(cd.buffer), nombre);

    offset += 30 + nombre.length + cuerpo.length;
  }

  const tamCentral = central.reduce((n, p) => n + p.length, 0);
  const fin = new DataView(new ArrayBuffer(22));
  fin.setUint32(0, 0x06054b50, true);
  fin.setUint16(8, archivos.length, true);
  fin.setUint16(10, archivos.length, true);
  fin.setUint32(12, tamCentral, true);
  fin.setUint32(16, offset, true);

  const todo = [...partes, ...central, new Uint8Array(fin.buffer)];
  const salida = new Uint8Array(todo.reduce((n, p) => n + p.length, 0));
  let pos = 0;
  for (const p of todo) {
    salida.set(p, pos);
    pos += p.length;
  }
  return salida;
}

const MAX_ENTRADAS = 200;
const MAX_TAMANO = 20 * 1024 * 1024;

/** Lee los archivos de un zip (metodos 0 y 8). Ignora carpetas y basura de macOS. */
export async function leerZip(bytes: Uint8Array): Promise<ArchivoZip[]> {
  const vista = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let eocd = -1;
  for (let i = bytes.length - 22; i >= Math.max(0, bytes.length - 22 - 65535); i--) {
    if (vista.getUint32(i, true) === 0x06054b50) {
      eocd = i;
      break;
    }
  }
  if (eocd < 0) throw new Error("No parece un archivo zip valido.");

  const total = vista.getUint16(eocd + 10, true);
  if (total > MAX_ENTRADAS) throw new Error("El zip trae demasiados archivos.");
  let pos = vista.getUint32(eocd + 16, true);
  const salida: ArchivoZip[] = [];
  const dec = new TextDecoder();

  for (let n = 0; n < total; n++) {
    if (vista.getUint32(pos, true) !== 0x02014b50) throw new Error("Zip danado (directorio central).");
    const metodo = vista.getUint16(pos + 10, true);
    const tamComp = vista.getUint32(pos + 20, true);
    const tamReal = vista.getUint32(pos + 24, true);
    const lNombre = vista.getUint16(pos + 28, true);
    const lExtra = vista.getUint16(pos + 30, true);
    const lComentario = vista.getUint16(pos + 32, true);
    const offsetLocal = vista.getUint32(pos + 42, true);
    const nombre = dec.decode(bytes.subarray(pos + 46, pos + 46 + lNombre));
    pos += 46 + lNombre + lExtra + lComentario;

    if (nombre.endsWith("/") || nombre.startsWith("__MACOSX/") || nombre.split("/").pop()!.startsWith(".")) continue;
    if (tamReal > MAX_TAMANO) throw new Error(`El archivo ${nombre} es demasiado grande.`);

    if (vista.getUint32(offsetLocal, true) !== 0x04034b50) throw new Error("Zip danado (encabezado local).");
    const inicio = offsetLocal + 30 + vista.getUint16(offsetLocal + 26, true) + vista.getUint16(offsetLocal + 28, true);
    const cuerpo = bytes.subarray(inicio, inicio + tamComp);
    let data: Uint8Array;
    if (metodo === 0) data = cuerpo.slice();
    else if (metodo === 8) data = await flujo(cuerpo, new DecompressionStream("deflate-raw"));
    else throw new Error(`Metodo de compresion no soportado en ${nombre}.`);
    salida.push({ name: nombre, data });
  }
  return salida;
}
