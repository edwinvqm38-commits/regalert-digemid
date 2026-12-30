// Llave de acceso del equipo: huella, rostro o PIN. La sesión del panel vive solo en
// memoria: al recargar o cerrar la página se vuelve a pedir.
import { ErrorApi, llamar, pedir } from "./sesion.js";

let token = null;
export const panelAbierto = () => token !== null;
export const cerrarPanel = () => (token = null);

const aBytes = (texto) => Uint8Array.from(atob(texto.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));
const aTexto = (bytes) =>
  bytes && btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
const conBytes = (lista) => lista?.map((c) => ({ ...c, id: aBytes(c.id) }));

/** Como pedir(), con la sesión del panel. */
export async function pedirPanel(ruta, cuerpo, method = cuerpo ? "POST" : "GET") {
  const archivo = cuerpo instanceof Blob;
  try {
    return await llamar(`/admin${ruta}`, {
      method,
      headers: { Authorization: `Bearer ${token}`, ...(cuerpo && !archivo && { "Content-Type": "application/json" }) },
      body: archivo ? cuerpo : cuerpo && JSON.stringify(cuerpo),
    });
  } catch (error) {
    // Venció la sesión del panel, no la de la web: basta con confirmar otra vez.
    if (error.estado === 401) {
      cerrarPanel();
      error.estado = 403;
      error.message = "Pasaron 30 minutos y cerramos el panel. Confirma otra vez con tu equipo.";
    }
    throw error;
  }
}

const nombreDelEquipo = () => {
  const ua = navigator.userAgent;
  return /iPhone|iPad/.test(ua) ? "iPhone o iPad" : /Android/.test(ua) ? "Celular Android" : /Windows/.test(ua) ? "PC con Windows" : /Mac/.test(ua) ? "Mac" : "Equipo";
};

/** Confirma con el equipo y abre el panel. La primera vez, o con `registrar`, lo registra. */
export async function abrirPanel(registrar = false) {
  if (!globalThis.PublicKeyCredential) throw new ErrorApi(0, "Este navegador no permite usar huella ni PIN. Prueba con Chrome actualizado.");
  const enviar = token ? pedirPanel : (ruta, cuerpo) => pedir(`/admin${ruta}`, cuerpo);
  const pedido = await enviar("/llave/opciones", { registrar });
  const publicKey = { ...pedido.opciones, challenge: aBytes(pedido.opciones.challenge) };
  let credencial;
  try {
    if (pedido.registrar) {
      publicKey.user = { ...publicKey.user, id: aBytes(publicKey.user.id) };
      publicKey.excludeCredentials = conBytes(publicKey.excludeCredentials);
      credencial = await navigator.credentials.create({ publicKey });
    } else {
      publicKey.allowCredentials = conBytes(publicKey.allowCredentials);
      credencial = await navigator.credentials.get({ publicKey });
    }
  } catch (error) {
    throw new ErrorApi(0, error.name === "InvalidStateError" ? "Este equipo ya está registrado." : "No se confirmó con el equipo. Intenta de nuevo.");
  }
  const { response: r } = credencial;
  const respuesta = {
    id: credencial.id, rawId: aTexto(credencial.rawId), type: credencial.type, clientExtensionResults: {},
    response: {
      clientDataJSON: aTexto(r.clientDataJSON),
      ...(pedido.registrar
        ? { attestationObject: aTexto(r.attestationObject), transports: r.getTransports?.() ?? [] }
        : { authenticatorData: aTexto(r.authenticatorData), signature: aTexto(r.signature), userHandle: aTexto(r.userHandle) ?? undefined }),
    },
  };
  ({ token } = await enviar(pedido.registrar ? "/llave/registrar" : "/llave/entrar", { respuesta, nombre: nombreDelEquipo() }));
}

export const subirAlPanel = (ruta, foto) => pedirPanel(ruta, foto, "POST");
