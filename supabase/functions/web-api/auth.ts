/** Sesiones de la web y comprobación de la cuenta de Google.
 *
 * La identidad sale del código que el bot entrega en el chat privado. Google es
 * un atajo: solo sirve después de vincularlo una vez con ese código. */
import { createRemoteJWKSet, type JWTVerifyGetKey, jwtVerify, SignJWT } from "npm:jose@5.9.6";

export const DURACION_SESION_SEGUNDOS = 8 * 60 * 60;
/** El panel mueve dinero y datos de otras personas: su sesión es corta. */
export const DURACION_ADMIN_SEGUNDOS = 30 * 60;
const DURACION_VINCULO_SEGUNDOS = 10 * 60;
const EMISORES_GOOGLE = ["https://accounts.google.com", "accounts.google.com"];
export const LARGO_MINIMO_SECRETO = 32;

/** Clave con la que se firman las sesiones. Sale de la clave de servicio de
 * Supabase, que la función ya tiene: no hay otro secreto que guardar. */
export async function derivarSecretoSesion(claveServicio: string): Promise<string> {
  if (!claveServicio) return "";
  const clave = await crypto.subtle.importKey(
    "raw", new TextEncoder().encode(claveServicio), { name: "HMAC", hash: "SHA-256" }, false, ["sign"],
  );
  const firma = await crypto.subtle.sign("HMAC", clave, new TextEncoder().encode("regalert-web/sesion/v1"));
  return Array.from(new Uint8Array(firma), (b) => b.toString(16).padStart(2, "0")).join("");
}

let clavesGoogle: JWTVerifyGetKey | undefined;

/** Identificador de la cuenta de Google, o null si la firma, el destinatario, la
 * vigencia o el nonce no corresponden. */
export async function idDeGoogle(
  idToken: string,
  clientId: string,
  nonce: string,
  claves?: JWTVerifyGetKey,
): Promise<string | null> {
  clavesGoogle ??= createRemoteJWKSet(new URL("https://www.googleapis.com/oauth2/v3/certs"));
  try {
    const { payload } = await jwtVerify(idToken, claves ?? clavesGoogle, {
      issuer: EMISORES_GOOGLE,
      audience: clientId,
      algorithms: ["RS256"],
      maxTokenAge: "10m",
      clockTolerance: 30,
      requiredClaims: ["exp", "iat", "sub", "nonce"],
    });
    return nonce && payload.nonce === nonce ? payload.sub ?? null : null;
  } catch {
    return null;
  }
}

// Cada uso tiene su emisor: un vínculo pendiente nunca sirve como sesión, ni una
// sesión normal como la del administrador.
const EMISOR_SESION = "regalert-web";
const EMISOR_ADMIN = "regalert-web-admin";
const EMISOR_VINCULO = "regalert-web-google";

async function firmar(emisor: string, sujeto: string, segundos: number, secreto: string): Promise<string> {
  return await new SignJWT({})
    .setProtectedHeader({ alg: "HS256" })
    .setSubject(sujeto)
    .setIssuer(emisor)
    .setIssuedAt()
    .setExpirationTime(`${segundos}s`)
    .sign(new TextEncoder().encode(secreto));
}

async function leer(emisor: string, token: string, secreto: string): Promise<{ sujeto: string; emitido: number } | null> {
  try {
    const { payload } = await jwtVerify(token, new TextEncoder().encode(secreto), {
      issuer: emisor,
      algorithms: ["HS256"],
      requiredClaims: ["exp", "sub"],
    });
    // Un token sin fecha cuenta como el más antiguo: cerrar las sesiones lo anula.
    return payload.sub ? { sujeto: payload.sub, emitido: payload.iat ?? 0 } : null;
  } catch {
    return null;
  }
}

export const crearSesion = (chatId: string, secreto: string) =>
  firmar(EMISOR_SESION, chatId, DURACION_SESION_SEGUNDOS, secreto);

export const crearSesionAdmin = (chatId: string, secreto: string) =>
  firmar(EMISOR_ADMIN, chatId, DURACION_ADMIN_SEGUNDOS, secreto);

async function leerDe(emisor: string, autorizacion: string | null, secreto: string) {
  const token = autorizacion?.match(/^Bearer (\S+)$/)?.[1];
  return token ? await leer(emisor, token, secreto) : null;
}
/** Chat de la sesión y segundo en que se emitió, o null si falta, venció o fue alterada. */
export const leerSesion = (autorizacion: string | null, secreto: string) => leerDe(EMISOR_SESION, autorizacion, secreto);
export const leerSesionAdmin = (autorizacion: string | null, secreto: string) => leerDe(EMISOR_ADMIN, autorizacion, secreto);

export const crearVinculo = (googleId: string, secreto: string) =>
  firmar(EMISOR_VINCULO, googleId, DURACION_VINCULO_SEGUNDOS, secreto);
export const leerVinculo = async (token: string, secreto: string) => (await leer(EMISOR_VINCULO, token, secreto))?.sujeto ?? null;
