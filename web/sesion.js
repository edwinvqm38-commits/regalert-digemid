// Entrada con un código que da el bot, o con Google una vez vinculado. La sesión
// se guarda solo en esta pestaña y dura 8 horas.
import { CONFIG } from "./config.js";

const TOKEN = "regalert.token";
const INTENTO = "regalert.google";
const VINCULO = "regalert.vinculo";
const DEMO = "regalert.demo";

export const configurada = () => Boolean(CONFIG.api && CONFIG.entrada);
export const enDemo = () => sessionStorage.getItem(DEMO) !== null;
export const abrirDemo = () => sessionStorage.setItem(DEMO, "1");
export const haySesion = () => enDemo() || sessionStorage.getItem(TOKEN) !== null;
/** Google ya confirmó a la persona y falta el código del bot para vincularla. */
export const faltaVincular = () => sessionStorage.getItem(VINCULO) !== null;
export function cerrarSesion() {
  for (const clave of [TOKEN, VINCULO, DEMO]) sessionStorage.removeItem(clave);
}

export class ErrorApi extends Error {
  constructor(estado, mensaje) {
    super(mensaje);
    this.estado = estado;
  }
}

export async function llamar(ruta, opciones) {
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

const autorizacion = () => ({ Authorization: `Bearer ${sessionStorage.getItem(TOKEN)}` });

/** Con `cuerpo` guarda un cambio; sin él, solo consulta. */
export async function pedir(ruta, cuerpo) {
  if (enDemo()) {
    const { responderDemo } = await import("./demo.js");
    const respuesta = responderDemo(ruta, cuerpo);
    if (!respuesta) throw new ErrorApi(404, "Esto no está en la demostración.");
    return respuesta;
  }
  const headers = autorizacion();
  return await llamar(ruta, cuerpo
    ? { method: "POST", headers: { ...headers, "Content-Type": "application/json" }, body: JSON.stringify(cuerpo) }
    : { headers });
}

/** Sube un archivo (Blob) o, con DELETE, quita uno. */
export async function cambiarArchivo(method, ruta, archivo) {
  if (enDemo()) throw new ErrorApi(0, "En la demostración no se guardan archivos. Entra con tu cuenta para subirlos.");
  return await llamar(ruta, { method, headers: autorizacion(), body: archivo });
}

const enviar = (ruta, cuerpo) =>
  llamar(ruta, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(cuerpo) });

function guardarSesion(token) {
  cerrarSesion();
  sessionStorage.setItem(TOKEN, token);
}

export async function entrarConCodigo(codigo) {
  const vinculo = sessionStorage.getItem(VINCULO) ?? undefined;
  try {
    guardarSesion((await enviar("/sesion", { codigo, vinculo })).token);
  } catch (error) {
    // 400: venció lo que había confirmado Google. Se sigue solo con el código.
    if (error.estado === 400) sessionStorage.removeItem(VINCULO);
    throw error;
  }
}

/** Google devuelve a /entrar con la identidad firmada; no se piden más permisos. */
export function irAGoogle() {
  const intento = { estado: crypto.randomUUID(), nonce: crypto.randomUUID() };
  sessionStorage.setItem(INTENTO, JSON.stringify(intento));
  location.assign(
    "https://accounts.google.com/o/oauth2/v2/auth?" + new URLSearchParams({
      client_id: CONFIG.clienteGoogle,
      redirect_uri: `${location.origin}/entrar`,
      response_type: "id_token",
      scope: "openid",
      state: intento.estado,
      nonce: intento.nonce,
      prompt: "select_account",
    }),
  );
}

/** Termina la entrada al volver de Google. No hace nada si no se viene de ahí. */
export async function volverDeGoogle() {
  if (location.pathname !== "/entrar") return;
  const datos = new URLSearchParams(location.hash.slice(1));
  const intento = JSON.parse(sessionStorage.getItem(INTENTO) ?? "null");
  sessionStorage.removeItem(INTENTO);
  history.replaceState(null, "", "/#entrar");
  if (!datos.has("id_token") && !datos.has("error")) return;
  if (datos.has("error")) throw new ErrorApi(0, "No se completó la entrada con Google.");
  if (!intento || datos.get("state") !== intento.estado) {
    throw new ErrorApi(0, "La entrada no coincide con este navegador. Intenta de nuevo.");
  }
  const { token, vinculo } = await enviar("/google", { id_token: datos.get("id_token"), nonce: intento.nonce });
  if (token) {
    guardarSesion(token);
    history.replaceState(null, "", "/#inicio");
  } else sessionStorage.setItem(VINCULO, vinculo);
}

export async function quitarGoogle() {
  await llamar("/google", { method: "DELETE", headers: autorizacion() });
}
