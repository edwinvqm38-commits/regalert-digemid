/** Lo que comparten el bot y la web al recibir un POES. */

// Limites de uso: cada revision con IA la paga el dueno del bot, asi que se
// acota cuantos POES puede subir un mismo chat por dia y el tamano del PDF.
// Los administradores no tienen tope.
export const POES_MAX_POR_DIA = 3;
export const POES_MAX_BYTES = 15 * 1024 * 1024;

/** Dispara un workflow de GitHub Actions de POES sin esperar al cron (que en
 * GitHub corre con horas de retraso). Necesita el secreto GH_DISPATCH_TOKEN
 * (token fine-grained con permiso Actions: write sobre este repo). Si falta o
 * falla, no pasa nada: el cron lo procesa igual mas tarde. */
export async function dispararWorkflowPoes(archivo: string, inputs?: Record<string, string>): Promise<boolean> {
  const token = Deno.env.get("GH_DISPATCH_TOKEN");
  if (!token) {
    console.error("POES_DISPATCH_SIN_TOKEN: falta el secreto GH_DISPATCH_TOKEN; el workflow esperara al cron");
    return false;
  }
  const repo = Deno.env.get("GH_DISPATCH_REPO") ?? "edwinvqm38-commits/regalert-digemid";
  try {
    const respuesta = await fetch(
      `https://api.github.com/repos/${repo}/actions/workflows/${archivo}/dispatches`,
      {
        method: "POST",
        headers: {
          "Authorization": `Bearer ${token}`,
          "Accept": "application/vnd.github+json",
          "X-GitHub-Api-Version": "2022-11-28",
        },
        body: JSON.stringify(inputs ? { ref: "main", inputs } : { ref: "main" }),
        signal: AbortSignal.timeout(5000),
      },
    );
    if (!respuesta.ok) {
      console.error("POES_DISPATCH_ERROR:", respuesta.status);
      return false;
    }
    return true;
  } catch (error) {
    console.error("POES_DISPATCH_ERROR:", error);
    return false;
  }
}

/** SHA-256 del PDF: el mismo archivo da siempre la misma huella. */
export async function huellaArchivo(bytes: Uint8Array): Promise<string> {
  const huella = await crypto.subtle.digest("SHA-256", bytes as BufferSource);
  return [...new Uint8Array(huella)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

export const COLUMNAS_REPETIDO = "id, file_name, estado, created_at, ultima_revision_ia_en, procedimientos_meta";

// deno-lint-ignore no-explicit-any
type Fila = Record<string, any>;

/** De los POES con la misma huella, el que evita analizar y cobrar otra vez: primero
 * el más avanzado. No cuenta un análisis fallido, cancelado o que no reconoció
 * procedimientos: ahí volver a intentarlo sí sirve. */
export function elegirRepetido(filas: Fila[]): Fila | null {
  const orden = ["revisado", "confirmado_ia", "cotizado", "pendiente_analisis"];
  return filas
    .filter((f) => f.estado === "pendiente_analisis" || (orden.includes(f.estado) && f.procedimientos_meta?.length > 0))
    .sort((a, b) => orden.indexOf(a.estado) - orden.indexOf(b.estado))[0] ?? null;
}
