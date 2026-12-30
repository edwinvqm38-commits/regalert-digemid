// Entrada con Telegram: código de un solo uso con PKCE. La sesión se guarda solo
// en esta pestaña y dura 8 horas.
import { CONFIG } from "./config.js";

const TOKEN = "regalert.token";
const INTENTO = "regalert.intento";
const DEMO = "regalert.demo";

const base64url = (bytes) =>
  btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
const azar = () => base64url(crypto.getRandomValues(new Uint8Array(32)));

export const configurada = () => Boolean(CONFIG.api && CONFIG.clienteTelegram);
export const enDemo = () => sessionStorage.getItem(DEMO) !== null;
export const abrirDemo = () => sessionStorage.setItem(DEMO, "1");
export const haySesion = () => enDemo() || sessionStorage.getItem(TOKEN) !== null;
export function cerrarSesion() {
  sessionStorage.removeItem(TOKEN);
  sessionStorage.removeItem(DEMO);
}

export class ErrorApi extends Error {
  constructor(estado, mensaje) {
    super(mensaje);
    this.estado = estado;
  }
}

async function llamar(ruta, opciones) {
  let respuesta;
  try {
    respuesta = await fetch(CONFIG.api + ruta, opciones);
  } catch {
    throw new ErrorApi(0, "No hay conexión con RegAlert. Revisa tu internet e intenta de nuevo.");
  }
  const cuerpo = await respuesta.json().catch(() => null);
  if (!respuesta.ok) throw new ErrorApi(respuesta.status, cuerpo?.error ?? "Algo falló. Intenta de nuevo.");
  return cuerpo;
}

export async function pedir(ruta) {
  if (enDemo()) {
    const { responderDemo } = await import("./demo.js");
    const respuesta = responderDemo(ruta);
    if (!respuesta) throw new ErrorApi(404, "Esto no está en la demostración.");
    return respuesta;
  }
  return await llamar(ruta, { headers: { Authorization: `Bearer ${sessionStorage.getItem(TOKEN)}` } });
}

/** Telegram devuelve a /entrar. Esa dirección debe estar en @BotFather tal cual. */
export async function entrar() {
  const intento = { estado: azar(), verificador: azar() };
  sessionStorage.setItem(INTENTO, JSON.stringify(intento));
  const resumen = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(intento.verificador));
  location.assign(
    "https://oauth.telegram.org/auth?" + new URLSearchParams({
      client_id: CONFIG.clienteTelegram,
      redirect_uri: `${location.origin}/entrar`,
      response_type: "code",
      scope: "openid profile",
      state: intento.estado,
      code_challenge: base64url(new Uint8Array(resumen)),
      code_challenge_method: "S256",
    }),
  );
}

/** Termina la entrada al volver de Telegram. Devuelve true si había algo que terminar. */
export async function volverDeTelegram() {
  const parametros = new URLSearchParams(location.search);
  if (!parametros.has("code") && !parametros.has("error")) return false;
  const intento = JSON.parse(sessionStorage.getItem(INTENTO) ?? "null");
  sessionStorage.removeItem(INTENTO);
  history.replaceState(null, "", "/");
  if (parametros.has("error")) throw new ErrorApi(0, "No se completó la entrada con Telegram.");
  if (!intento || parametros.get("state") !== intento.estado) {
    throw new ErrorApi(0, "La entrada no coincide con este navegador. Intenta de nuevo.");
  }
  sessionStorage.removeItem(DEMO);
  const { token } = await llamar("/sesion", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ codigo: parametros.get("code"), verificador: intento.verificador }),
  });
  sessionStorage.setItem(TOKEN, token);
  return true;
}
