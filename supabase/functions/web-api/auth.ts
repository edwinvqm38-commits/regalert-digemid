/** Entrada a la web con Telegram (OpenID Connect) y sesiones propias.
 *
 * Telegram firma quién es la persona; aquí se comprueba esa firma y se entrega
 * una sesión corta. La web nunca recibe claves de Supabase ni de Telegram. */
import { createRemoteJWKSet, type JWTVerifyGetKey, jwtVerify, SignJWT } from "npm:jose@5.9.6";

export const EMISOR_TELEGRAM = "https://oauth.telegram.org";
const EMISOR_SESION = "regalert-web";
export const DURACION_SESION_SEGUNDOS = 8 * 60 * 60;
const LARGO_MINIMO_SECRETO = 32;

export type ConfigAuth = {
  clientId: string;
  clientSecret: string;
  secretoSesion: string;
};

export class AccesoDenegado extends Error {}

export function configuracionCompleta(config: ConfigAuth): boolean {
  return Boolean(config.clientId && config.clientSecret) &&
    config.secretoSesion.length >= LARGO_MINIMO_SECRETO;
}

/** Clave con la que se firman las sesiones. Sale del secreto de Telegram, así hay
 * una sola clave que cuidar; renovarla en @BotFather cierra todas las sesiones. */
export async function derivarSecretoSesion(clientSecret: string): Promise<string> {
  if (!clientSecret) return "";
  const clave = await crypto.subtle.importKey(
    "raw", new TextEncoder().encode(clientSecret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"],
  );
  const firma = await crypto.subtle.sign("HMAC", clave, new TextEncoder().encode("regalert-web/sesion/v1"));
  return Array.from(new Uint8Array(firma), (b) => b.toString(16).padStart(2, "0")).join("");
}

/** Cambia el código de un solo uso por el id_token. */
export async function canjearCodigo(
  config: ConfigAuth,
  datos: { codigo: string; verificador: string; redirectUri: string },
  buscar: typeof fetch = fetch,
): Promise<string> {
  const respuesta = await buscar(`${EMISOR_TELEGRAM}/token`, {
    method: "POST",
    headers: {
      "Authorization": `Basic ${btoa(`${config.clientId}:${config.clientSecret}`)}`,
      "Content-Type": "application/x-www-form-urlencoded",
    },
    body: new URLSearchParams({
      grant_type: "authorization_code",
      code: datos.codigo,
      redirect_uri: datos.redirectUri,
      client_id: config.clientId,
      code_verifier: datos.verificador,
    }),
    signal: AbortSignal.timeout(10_000),
  });
  if (!respuesta.ok) throw new AccesoDenegado(`token ${respuesta.status}`);
  const cuerpo = await respuesta.json();
  if (typeof cuerpo?.id_token !== "string") throw new AccesoDenegado("sin id_token");
  return cuerpo.id_token;
}

let clavesTelegram: JWTVerifyGetKey | undefined;

/** Comprueba la firma, el emisor, el destinatario y la vigencia. Devuelve el
 * id numérico de Telegram, que viene en `id`; `sub` es otro identificador. */
export async function idDeTelegram(
  idToken: string,
  clientId: string,
  claves?: JWTVerifyGetKey,
): Promise<string> {
  clavesTelegram ??= createRemoteJWKSet(new URL(`${EMISOR_TELEGRAM}/.well-known/jwks.json`));
  try {
    const { payload } = await jwtVerify(idToken, claves ?? clavesTelegram, {
      issuer: EMISOR_TELEGRAM,
      audience: clientId,
      algorithms: ["RS256", "ES256"],
      maxTokenAge: "10m",
      clockTolerance: 30,
      requiredClaims: ["exp", "iat"],
    });
    const id = String(payload.id ?? "");
    if (!/^[1-9]\d{0,19}$/.test(id)) throw new AccesoDenegado("id_token sin id");
    return id;
  } catch (error) {
    if (error instanceof AccesoDenegado) throw error;
    throw new AccesoDenegado("id_token inválido");
  }
}

export async function crearSesion(telegramId: string, secreto: string): Promise<string> {
  return await new SignJWT({})
    .setProtectedHeader({ alg: "HS256" })
    .setSubject(telegramId)
    .setIssuer(EMISOR_SESION)
    .setIssuedAt()
    .setExpirationTime(`${DURACION_SESION_SEGUNDOS}s`)
    .sign(new TextEncoder().encode(secreto));
}

/** Id de Telegram de la sesión, o null si falta, venció o fue alterada. */
export async function leerSesion(autorizacion: string | null, secreto: string): Promise<string | null> {
  const token = autorizacion?.match(/^Bearer (\S+)$/)?.[1];
  if (!token) return null;
  try {
    const { payload } = await jwtVerify(token, new TextEncoder().encode(secreto), {
      issuer: EMISOR_SESION,
      algorithms: ["HS256"],
      requiredClaims: ["exp", "sub"],
    });
    return payload.sub ?? null;
  } catch {
    return null;
  }
}
