/** Piezas que comparten las rutas de las personas y las del administrador. */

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
