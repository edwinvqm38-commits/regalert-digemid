// Hace preguntas reales al mismo codigo que usa /consulta, sin desplegar nada.
// Solo lectura: bloquea toda escritura en Supabase y cualquier mensaje de Telegram.
const RUTA = "supabase/functions/telegram-bot/";
const TOPE_TOKENS = 1_500_000;
const RPC_LECTURA = ["buscar_paginas_texto", "sugerir_alertas_similares"];
const base = Deno.env.get("SUPABASE_URL") ?? "";
if (!base || !Deno.env.get("DEEPSEEK_API_KEY")) throw new Error("Faltan SUPABASE_URL o DEEPSEEK_API_KEY");

let tokens = 0;
let llamadas: string[] = [];
const fetchReal = globalThis.fetch;
globalThis.fetch = async (input: any, init?: any) => {
  const url = new URL(typeof input === "string" || input instanceof URL ? String(input) : input.url);
  const metodo = String(init?.method ?? input?.method ?? "GET").toUpperCase();
  const esBase = url.origin === new URL(base).origin;
  const esIa = ["api.deepseek.com", "generativelanguage.googleapis.com"].includes(url.hostname);
  const lectura = esBase && (metodo === "GET" || metodo === "HEAD" ||
    (metodo === "POST" && RPC_LECTURA.some((r) => url.pathname === `/rest/v1/rpc/${r}`)));
  if (!lectura && !esIa) throw new Error(`Bloqueado por la prueba: ${metodo} ${url.hostname}${url.pathname}`);
  if (esIa && tokens > TOPE_TOKENS) throw new Error("Tope de tokens de la prueba alcanzado");
  const r = await fetchReal(input, init);
  if (esIa) {
    const d = await r.clone().json().catch(() => ({}));
    const u = d.usage ?? {};
    const g = d.usageMetadata ?? {};
    const n = (u.total_tokens ?? 0) + (g.totalTokenCount ?? 0);
    tokens += n;
    llamadas.push(`${url.hostname.split(".")[1]} ${r.status} ${d.model ?? d.modelVersion ?? ""} ent=${u.prompt_tokens ?? g.promptTokenCount ?? 0} sal=${u.completion_tokens ?? g.candidatesTokenCount ?? 0}`);
  }
  return r;
};

// Copia temporal de index.ts que exporta la funcion en vez de levantar el servidor.
const original = await Deno.readTextFile(RUTA + "index.ts");
const arranque = "serve(telegramWebhookHandler);";
if (original.split(arranque).length !== 2) throw new Error("No se encontro el arranque del servidor");
const copia = `${RUTA}index_prueba_ia.ts`;
await Deno.writeTextFile(copia, original.replace(arranque, "export { answerConsulta, supabase };"));
try {
  const { answerConsulta, supabase } = await import(new URL(`../../${copia}`, import.meta.url).href);
  const { routeConsultaConIA } = await import("../../supabase/functions/telegram-bot/consulta_router_ia.ts");
  const { textoConfianza } = await import("../../supabase/functions/_shared/confianza.ts");
  const preguntas = JSON.parse(await Deno.readTextFile("tests/respuestas_ia/preguntas.json"));
  const { data: normas, error } = await supabase.from("digemid_normas").select("document_key, estado_vigencia");
  if (error) throw error;
  const estado = new Map(normas.map((n: any) => [n.document_key, n.estado_vigencia]));
  for (const q of preguntas) {
    llamadas = [];
    console.log(`\n##### ${q.id} [${q.tipo}] ${q.p}`);
    try {
      const ruta = await routeConsultaConIA(q.p, {
        deepseekApiKey: Deno.env.get("DEEPSEEK_API_KEY"), geminiApiKey: Deno.env.get("GEMINI_API_KEY"), geminiModel: "gemini-flash-latest",
      }).catch(() => null);
      const r = await answerConsulta(q.p);
      const fuentes = [...new Set(r.sources.map((s: any) => `${s.documentKey}=${estado.get(s.documentKey) ?? "?"}`))];
      console.log(`RUTA: ${ruta?.route ?? "null"}${ruta?.clarification ? " " + ruta.clarification : ""} | BLOQUEADA: ${r.blocked ?? "-"}`);
      console.log(`FUENTES: ${fuentes.join(", ")}`);
      console.log(`RESPUESTA:\n${r.answer}`);
      console.log(`CONFIANZA:\n${r.confianza ? textoConfianza(r.confianza) : "-"}`);
    } catch (e) {
      console.log(`ERROR: ${(e as Error).message.slice(0, 200)}`);
    }
    console.log(`IA: ${llamadas.join(" ; ")}`);
  }
  console.log(`\nTOTAL TOKENS: ${tokens}`);
} finally {
  await Deno.remove(copia);
}
