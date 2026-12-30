/** Llaves de acceso (WebAuthn): la huella, el rostro o el PIN del equipo. Prueban
 * que la persona está frente a su equipo, algo que un código robado no puede. */
import {
  generateAuthenticationOptions,
  generateRegistrationOptions,
  verifyAuthenticationResponse,
  verifyRegistrationResponse,
} from "npm:@simplewebauthn/server@14.2.1";

export type Llave = {
  id: string;
  clave_publica: string;
  contador: number;
  transportes: string[];
  nombre: string;
  creado_en?: string;
  usado_en?: string | null;
};

const aTexto = (bytes: Uint8Array) => btoa(String.fromCharCode(...bytes));
const aBytes = (texto: string) => Uint8Array.from(atob(texto), (c) => c.charCodeAt(0));
/** La llave queda atada a la dirección de la página: otra que la imite no puede usarla. */
const sitio = (origen: string) => new URL(origen).hostname;
const referencia = (llaves: Llave[]) => llaves.map((l) => ({ id: l.id, transports: l.transportes }));

export const opcionesDeRegistro = (origen: string, chatId: string, llaves: Llave[]) =>
  generateRegistrationOptions({
    rpName: "RegAlert",
    rpID: sitio(origen),
    userName: "Administrador de RegAlert",
    userID: new TextEncoder().encode(chatId),
    excludeCredentials: referencia(llaves),
    authenticatorSelection: { residentKey: "preferred", userVerification: "required" },
  });

export const opcionesDeEntrada = (origen: string, llaves: Llave[]) =>
  generateAuthenticationOptions({
    rpID: sitio(origen), allowCredentials: referencia(llaves) as never, userVerification: "required",
  });

/** La llave nueva, o null si la respuesta no corresponde al reto ni a esta página. */
export async function comprobarRegistro(respuesta: unknown, reto: string, origen: string): Promise<Omit<Llave, "nombre"> | null> {
  try {
    const { verified, registrationInfo } = await verifyRegistrationResponse({
      response: respuesta as never, expectedChallenge: reto, expectedOrigin: origen, expectedRPID: sitio(origen),
      requireUserVerification: true,
    });
    if (!verified) return null;
    const { id, publicKey, counter, transports } = registrationInfo.credential;
    return { id, clave_publica: aTexto(publicKey), contador: counter, transportes: transports ?? [] };
  } catch {
    return null;
  }
}

/** El contador nuevo de la llave, o null si la firma no vale. */
export async function comprobarEntrada(respuesta: unknown, llave: Llave, reto: string, origen: string): Promise<number | null> {
  try {
    const { verified, authenticationInfo } = await verifyAuthenticationResponse({
      response: respuesta as never, expectedChallenge: reto, expectedOrigin: origen, expectedRPID: sitio(origen),
      requireUserVerification: true,
      credential: {
        id: llave.id, publicKey: aBytes(llave.clave_publica), counter: Number(llave.contador), transports: llave.transportes as never,
      },
    });
    return verified ? authenticationInfo.newCounter : null;
  } catch {
    return null;
  }
}
