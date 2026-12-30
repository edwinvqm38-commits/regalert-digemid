/** Código de un solo uso para entrar a la web: lo entrega el bot y lo canjea web-api.
 * En la base solo se guarda su huella. */

// Sin 0, O, 1, I ni L, que se confunden al copiarlos a mano.
const ALFABETO = "ABCDEFGHJKMNPQRSTUVWXYZ23456789";
const LARGO = 8;
export const MINUTOS_CODIGO_WEB = 10;

export function generarCodigoWeb(): string {
  let codigo = "";
  while (codigo.length < LARGO) {
    // Se descartan los valores sobrantes para que todas las letras salgan por igual.
    for (const byte of crypto.getRandomValues(new Uint8Array(LARGO * 2))) {
      if (codigo.length < LARGO && byte < 256 - (256 % ALFABETO.length)) codigo += ALFABETO[byte % ALFABETO.length];
    }
  }
  return codigo;
}

export const mostrarCodigoWeb = (codigo: string): string => `${codigo.slice(0, 4)}-${codigo.slice(4)}`;

/** Acepta minúsculas, espacios y guiones. null si no puede ser un código. */
export function normalizarCodigoWeb(texto: unknown): string | null {
  if (typeof texto !== "string" || texto.length > 40) return null;
  const codigo = texto.toUpperCase().replace(/[^A-Z0-9]/g, "");
  return codigo.length === LARGO && [...codigo].every((letra) => ALFABETO.includes(letra)) ? codigo : null;
}

export async function huellaCodigoWeb(codigo: string): Promise<string> {
  const huella = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(`regalert-web/${codigo}`));
  return Array.from(new Uint8Array(huella), (b) => b.toString(16).padStart(2, "0")).join("");
}
