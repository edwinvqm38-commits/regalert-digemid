/** Archivos que sustentan una observación: qué se acepta y cuánto. */
export const MAX_ARCHIVO = 10 * 1024 * 1024;
export const MAX_POR_OBSERVACION = 5;
/** El plan gratuito de Supabase incluye 1 GB para todo el proyecto. */
export const MAX_POR_CUENTA = 50 * 1024 * 1024;

export type Tipo = { mime: "application/pdf" | "image/jpeg"; extension: "pdf" | "jpg" };

/** El tipo sale del contenido, no de lo que declara el navegador. La web convierte
 * las fotos a JPEG antes de enviarlas. */
export function tipoDeArchivo(bytes: Uint8Array): Tipo | null {
  if (new TextDecoder("latin1").decode(bytes.subarray(0, 5)) === "%PDF-") return { mime: "application/pdf", extension: "pdf" };
  if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) return { mime: "image/jpeg", extension: "jpg" };
  return null;
}

export function limpiarNombre(nombre: string | null, tipo: Tipo): string {
  const limpio = (nombre ?? "").normalize("NFC").replace(/[\p{C}/\\]/gu, " ").replace(/\s+/g, " ").trim().slice(0, 120);
  return limpio || `sustento.${tipo.extension}`;
}
