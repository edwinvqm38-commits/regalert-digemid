/** Piezas que comparten las rutas de las personas y las del administrador. */
import { tipoDeArchivo } from "./sustentos.ts";

// deno-lint-ignore no-explicit-any
export type Fila = Record<string, any>;
export type Pagina = { filas: Fila[]; total: number };
export type Responder = (estado: number, cuerpo: unknown) => Response;
export type Rechazar = (estado: number, mensaje: string) => Response;

export const POR_PAGINA = 20;
const MAX_CUERPO = 12_000;

export const NOMBRES_PLAN: Record<string, string> = {
  basico: "Básico",
  consultoria: "Consultoría",
  empresarial: "Empresarial",
};
/** El pago guarda un plan, "poes:<id>" o "recarga:<consultas>". */
export function conceptoPago(nivel: string): string {
  if (nivel.startsWith("poes:")) return "Revisión de POES";
  if (nivel.startsWith("recarga:")) return `Recarga de ${nivel.slice("recarga:".length)} consultas`;
  return `Plan ${NOMBRES_PLAN[nivel] ?? nivel}`;
}

export async function leerCuerpo(request: Request): Promise<Fila | null> {
  const crudo = await request.text();
  if (crudo.length > MAX_CUERPO) return null;
  try {
    const cuerpo = JSON.parse(crudo);
    return cuerpo && typeof cuerpo === "object" ? cuerpo : null;
  } catch {
    return null;
  }
}

/** null si pasa del máximo. El tamaño declarado evita leer entero lo que se va a rechazar. */
export async function leerArchivo(request: Request, maximo: number): Promise<Uint8Array | null> {
  if (Number(request.headers.get("Content-Length") ?? 0) > maximo) return null;
  const bytes = new Uint8Array(await request.arrayBuffer());
  return bytes.length > maximo ? null : bytes;
}

const MAX_CAPTURA = 5 * 1024 * 1024;
export type Origen = "cliente" | "admin";

/** La foto de la captura de Yape, o la respuesta que explica por qué no sirve. La web la manda como JPEG. */
export async function leerCaptura(request: Request, error: Rechazar): Promise<Uint8Array | Response> {
  const bytes = await leerArchivo(request, MAX_CAPTURA);
  if (!bytes) return error(413, "La captura pesa más de 5 MB.");
  if (tipoDeArchivo(bytes)?.extension !== "jpg") return error(415, "Sube la captura como foto (JPG o PNG).");
  return bytes;
}
