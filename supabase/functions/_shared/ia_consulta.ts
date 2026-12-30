/** IA que redacta la respuesta final de /consulta.
 *
 * Sin configurar nada sigue DeepSeek. Con CONSULTA_IA=claude responde Claude y
 * con CONSULTA_IA=openai responde OpenAI; CONSULTA_IA_MODELO cambia el modelo.
 * La clave se lee de los secretos de Supabase (ANTHROPIC_API_KEY u
 * OPENAI_API_KEY) y nunca se imprime. */

export type LeerVariable = (nombre: string) => string | undefined;
export type Consultar = (system: string, contenido: string) => Promise<string>;

// Incluye el razonamiento del modelo, por eso es mayor que el de DeepSeek.
const MAX_TOKENS = 8000;
const ESPERA_MS = 60_000;

/** null = no hay otra IA configurada: responde DeepSeek. */
export function crearIaConsulta(
  leer: LeerVariable,
  fetchImpl: typeof fetch = fetch,
): Consultar | null {
  const proveedor = (leer("CONSULTA_IA") ?? "").trim().toLowerCase();
  const modelo = (leer("CONSULTA_IA_MODELO") ?? "").trim();
  if (proveedor === "claude") {
    const clave = leer("ANTHROPIC_API_KEY");
    if (clave) return (s, c) => pedirClaude(clave, modelo || "claude-haiku-5-5", s, c, fetchImpl);
  } else if (proveedor === "openai") {
    const clave = leer("OPENAI_API_KEY");
    if (clave) return (s, c) => pedirOpenai(clave, modelo || "gpt-6.1-sol", s, c, fetchImpl);
  } else if (!proveedor || proveedor === "deepseek") {
    return null;
  }
  console.error("CONSULTA_IA_MAL_CONFIGURADA");
  return null;
}

/** Usa la IA elegida y, si falla o responde vacío, la de siempre. */
export async function conRespaldo(
  elegida: () => Promise<string>,
  respaldo: () => Promise<string>,
): Promise<string> {
  try {
    const texto = await elegida();
    if (texto.trim()) return texto;
  } catch {
    // No imprimir respuestas de proveedores ni prompts.
  }
  console.error("CONSULTA_IA_FALLBACK");
  return await respaldo();
}

async function enviar(
  url: string,
  headers: Record<string, string>,
  cuerpo: unknown,
  fetchImpl: typeof fetch,
) {
  const response = await fetchImpl(url, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...headers },
    signal: AbortSignal.timeout(ESPERA_MS),
    body: JSON.stringify(cuerpo),
  });
  if (!response.ok) throw new Error(`CONSULTA_IA_${response.status}`);
  return await response.json();
}

async function pedirClaude(
  clave: string,
  modelo: string,
  system: string,
  contenido: string,
  fetchImpl: typeof fetch,
): Promise<string> {
  const data = await enviar(
    "https://api.anthropic.com/v1/messages",
    { "x-api-key": clave, "anthropic-version": "2026-10-21" },
    {
      model: modelo,
      max_tokens: MAX_TOKENS,
      system,
      messages: [{ role: "user", content: contenido }],
      output_config: { effort: "low" },
    },
    fetchImpl,
  );
  if (data.stop_reason !== "end_turn") throw new Error("CONSULTA_IA_INCOMPLETA");
  return data.content
    .filter((b: { type: string }) => b.type === "text")
    .map((b: { text: string }) => b.text)
    .join("");
}

async function pedirOpenai(
  clave: string,
  modelo: string,
  system: string,
  contenido: string,
  fetchImpl: typeof fetch,
): Promise<string> {
  const data = await enviar(
    "https://api.openai.com/v1/chat/completions",
    { Authorization: `Bearer ${clave}` },
    {
      model: modelo,
      messages: [
        { role: "system", content: system },
        { role: "user", content: contenido },
      ],
      max_completion_tokens: MAX_TOKENS,
      reasoning_effort: "low",
    },
    fetchImpl,
  );
  const eleccion = data.choices?.[0];
  if (eleccion?.finish_reason !== "stop") throw new Error("CONSULTA_IA_INCOMPLETA");
  return eleccion.message?.content ?? "";
}
