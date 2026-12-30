import { strict as assert } from "node:assert";
import { conRespaldo, crearIaConsulta } from "./ia_consulta.ts";

const variables = (v: Record<string, string>) => (nombre: string) => v[nombre];

function servidor(cuerpo: unknown, estado = 200) {
  const pedidos: { url: string; headers: Record<string, string>; body: any }[] = [];
  const falso = ((url: string, init: any) => {
    pedidos.push({ url, headers: init.headers, body: JSON.parse(init.body) });
    return Promise.resolve(new Response(JSON.stringify(cuerpo), { status: estado }));
  }) as unknown as typeof fetch;
  return { falso, pedidos };
}

Deno.test("sin CONSULTA_IA sigue DeepSeek aunque exista otra clave", () => {
  assert.equal(crearIaConsulta(variables({ ANTHROPIC_API_KEY: "k", OPENAI_API_KEY: "k" })), null);
});

Deno.test("elegir una IA sin su clave no rompe el bot", () => {
  assert.equal(crearIaConsulta(variables({ CONSULTA_IA: "claude" })), null);
  assert.equal(crearIaConsulta(variables({ CONSULTA_IA: "otra", ANTHROPIC_API_KEY: "k" })), null);
});

Deno.test("Claude: une solo los bloques de texto", async () => {
  const { falso, pedidos } = servidor({
    stop_reason: "end_turn",
    content: [{ type: "thinking", thinking: "" }, { type: "text", text: "Sí, " }, { type: "text", text: "art. 5" }],
  });
  const ia = crearIaConsulta(variables({ CONSULTA_IA: "Claude", ANTHROPIC_API_KEY: "k" }), falso)!;
  assert.equal(await ia("sistema", "pregunta"), "Sí, art. 5");
  assert.equal(pedidos[0].headers["x-api-key"], "k");
  assert.equal(pedidos[0].body.model, "claude-haiku-5-5");
  assert.equal(pedidos[0].body.system, "sistema");
  assert.ok(!("temperature" in pedidos[0].body));
});

Deno.test("OpenAI: respeta el modelo elegido", async () => {
  const { falso, pedidos } = servidor({ choices: [{ finish_reason: "stop", message: { content: "ok" } }] });
  const ia = crearIaConsulta(
    variables({ CONSULTA_IA: "openai", OPENAI_API_KEY: "k", CONSULTA_IA_MODELO: "gpt-6-luna" }),
    falso,
  )!;
  assert.equal(await ia("s", "u"), "ok");
  assert.equal(pedidos[0].body.model, "gpt-6-luna");
});

Deno.test("una respuesta cortada, vacía o con error pasa al respaldo", async () => {
  const casos: [unknown, number][] = [
    [{ stop_reason: "max_tokens", content: [{ type: "text", text: "a med" }] }, 200],
    [{ stop_reason: "end_turn", content: [] }, 200],
    [{ error: {} }, 402],
  ];
  for (const [cuerpo, estado] of casos) {
    const ia = crearIaConsulta(
      variables({ CONSULTA_IA: "claude", ANTHROPIC_API_KEY: "k" }),
      servidor(cuerpo, estado).falso,
    )!;
    assert.equal(await conRespaldo(() => ia("s", "u"), () => Promise.resolve("deepseek")), "deepseek");
  }
});
