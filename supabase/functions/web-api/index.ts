/** Función web-api: une las rutas con Supabase. Separada del bot a propósito,
 * para que un fallo de la web no afecte a Telegram. */
import { createClient } from "@supabase/supabase-js";
import { CLIENTE_GOOGLE, EN_PRUEBA, ORIGENES } from "./ajustes.ts";
import { COLUMNAS_REPETIDO, dispararWorkflowPoes, elegirRepetido } from "../_shared/poes_entrada.ts";
import { derivarSecretoSesion } from "./auth.ts";
import { atender, type Datos } from "./handler.ts";

const claveServicio = Deno.env.get("SUPABASE_SERVICE_ROLE_KEY") ?? "";
const supabase = createClient(
  Deno.env.get("SUPABASE_URL") ?? "",
  claveServicio,
  { auth: { persistSession: false } },
);

const BUCKET = "poes-usuarios";
const BUCKET_SUSTENTOS = "poes-sustentos";
const SEGUNDOS_ENLACE = 300;
const LISTA_POES = "id, file_name, estado, total_paginas, created_at, ultima_revision_ia_en, igual_a, resumen:avance->resumen";
const ALERTA = "id, document_key, title, published_date, file_url, detail_url, digemid_documento_paginas(text_content)";
const NORMA = "document_key, titulo, anio, fecha_publicacion, estado_vigencia, vigencia_norma_fuente, " +
  "vigencia_observacion, vigencia_cita, vigencia_fuente_url, source_url, pdf_url";

// deno-lint-ignore no-explicit-any
function exigir<T>(respuesta: { data: T; error: any }): T {
  if (respuesta.error) throw new Error(respuesta.error.message);
  return respuesta.data;
}

const datos: Datos = {
  async usarCodigo(huella) {
    const fila = exigir(
      await supabase.from("digemid_web_codigos").delete().eq("codigo_hash", huella)
        .gt("expira_en", new Date().toISOString()).select("telegram_chat_id").maybeSingle(),
    );
    return fila?.telegram_chat_id ?? null;
  },
  async chatDeGoogle(googleId) {
    const fila = exigir(
      await supabase.from("digemid_web_google").select("telegram_chat_id").eq("google_sub", googleId).maybeSingle(),
    );
    return fila?.telegram_chat_id ?? null;
  },
  async vincularGoogle(googleId, chatId) {
    // Una cuenta de Google por cuenta del bot: la nueva reemplaza a la anterior.
    await datos.quitarGoogle(chatId);
    exigir(await supabase.from("digemid_web_google").upsert({ google_sub: googleId, telegram_chat_id: chatId }));
  },
  async quitarGoogle(chatId) {
    exigir(await supabase.from("digemid_web_google").delete().eq("telegram_chat_id", chatId));
  },
  async tieneGoogle(chatId) {
    const fila = exigir(
      await supabase.from("digemid_web_google").select("telegram_chat_id").eq("telegram_chat_id", chatId).maybeSingle(),
    );
    return fila !== null;
  },
  // telegram_user_id igual al chat: solo cuentas personales, nunca un grupo.
  async usuario(chatId) {
    return exigir(
      await supabase.from("digemid_bot_usuarios").select("nombre, telefono, prueba_estado")
        .eq("telegram_chat_id", chatId).eq("telegram_user_id", chatId).eq("estado", "activo").maybeSingle(),
    );
  },
  async suscripcion(chatId) {
    return exigir(
      await supabase.from("digemid_suscripciones").select("nivel, estado, fecha_fin")
        .eq("telegram_chat_id", chatId).maybeSingle(),
    );
  },
  async pagos(chatId) {
    return exigir(
      await supabase.from("digemid_pagos_yape").select("nivel, monto_esperado, codigo_operacion, estado, creado_at")
        .eq("chat_id", chatId).order("creado_at", { ascending: false }).limit(50),
    ) ?? [];
  },
  async crearPago(chatId, concepto, monto, codigo) {
    const { data, error } = await supabase.from("digemid_pagos_yape")
      .insert({ chat_id: chatId, nivel: concepto, monto_esperado: monto, codigo_operacion: codigo }).select("id").single();
    if (error?.code === "23505") return null;
    if (error) throw new Error(error.message);
    return data.id;
  },
  async documentos(chatId) {
    return exigir(
      await supabase.from("digemid_poes").select(LISTA_POES)
        .eq("chat_id", chatId).order("created_at", { ascending: false }).limit(200),
    ) ?? [];
  },
  async documento(chatId, id) {
    return exigir(
      await supabase.from("digemid_poes")
        .select(`${LISTA_POES}, storage_path, informe_path, cotizacion, procedimientos_meta, reporte_mecanico, reporte_ia, avance, avance_en, anterior_id`)
        .eq("chat_id", chatId).eq("id", id).maybeSingle(),
    );
  },
  async repetido(chatId, huella) {
    return elegirRepetido(exigir(
      await supabase.from("digemid_poes").select(COLUMNAS_REPETIDO).eq("chat_id", chatId).eq("huella_archivo", huella)
        .order("created_at", { ascending: false }),
    ) ?? []);
  },
  async crearDocumento(chatId, nombre, pdf, huella, anterior) {
    const archivos = supabase.storage.from(BUCKET);
    const ruta = `${chatId}/${Date.now()}_${crypto.randomUUID()}.pdf`;
    exigir(await archivos.upload(ruta, pdf, { contentType: "application/pdf" }));
    const { data, error } = await supabase.from("digemid_poes")
      .insert({
        chat_id: chatId, file_name: nombre, storage_path: ruta, huella_archivo: huella, anterior_id: anterior,
        estado: "pendiente_analisis",
      }).select("id").single();
    if (error) {
      await archivos.remove([ruta]);
      throw new Error(error.message);
    }
    // Si el aviso falla, el analizador igual lo recoge en su siguiente vuelta.
    await dispararWorkflowPoes("digemid-poes-analizar-pendientes.yml");
    return data.id;
  },
  async guardarAvance(chatId, id, avance, previo) {
    const cambio = supabase.from("digemid_poes").update({ avance, avance_en: new Date().toISOString() })
      .eq("chat_id", chatId).eq("id", id);
    const filas = exigir(await (previo ? cambio.eq("avance_en", previo) : cambio.is("avance_en", null)).select("id"));
    return Boolean(filas?.length);
  },
  async sustentos(chatId) {
    return exigir(
      await supabase.from("digemid_poes_sustentos").select("id, poes_id, observacion, nombre, ruta, bytes, creado_en")
        .eq("chat_id", chatId).order("creado_en"),
    ) ?? [];
  },
  async guardarSustento(fila, bytes, mime) {
    const archivos = supabase.storage.from(BUCKET_SUSTENTOS);
    exigir(await archivos.upload(fila.ruta, bytes, { contentType: mime }));
    const { error } = await supabase.from("digemid_poes_sustentos").insert(fila);
    if (error) {
      await archivos.remove([fila.ruta]);
      throw new Error(error.message);
    }
  },
  async quitarSustento(chatId, fila) {
    // Primero el archivo: si falla, la persona aún lo ve y puede volver a intentarlo.
    exigir(await supabase.storage.from(BUCKET_SUSTENTOS).remove([fila.ruta]));
    exigir(await supabase.from("digemid_poes_sustentos").delete().eq("chat_id", chatId).eq("id", fila.id));
  },
  async textoPagina(chatId, id, numero) {
    const fila = exigir(
      await supabase.from("digemid_poes").select(`texto:paginas_texto->>${numero - 1}`)
        .eq("chat_id", chatId).eq("id", id).maybeSingle(),
    ) as { texto: string | null } | null;
    return fila?.texto ?? null;
  },
  async textoCompleto(chatId, id) {
    const fila = exigir(
      await supabase.from("digemid_poes").select("paginas_texto").eq("chat_id", chatId).eq("id", id).maybeSingle(),
    );
    return Array.isArray(fila?.paginas_texto) ? fila.paginas_texto.map((p: unknown) => String(p ?? "")) : null;
  },
  async perfil(chatId) {
    return exigir(await supabase.from("digemid_web_perfil").select("*").eq("telegram_chat_id", chatId).maybeSingle());
  },
  async guardarPerfil(chatId, cambios) {
    exigir(
      await supabase.from("digemid_web_perfil")
        .upsert({ telegram_chat_id: chatId, ...cambios, actualizado_en: new Date().toISOString() }),
    );
  },
  async vigencias(claves) {
    return exigir(
      await supabase.from("digemid_normas").select("document_key, estado_vigencia, source_url, pdf_url").in("document_key", claves),
    ) ?? [];
  },
  async baseLegal() {
    // La base entrega hasta 1000 filas por pedido.
    const filas: Record<string, unknown>[] = [];
    for (let desde = 0;; desde += 1000) {
      const parte = exigir(
        await supabase.from("digemid_normas")
          .select("titulo, tipo_norma, estado_vigencia, file_storage_path, process_status, source_url, pdf_url, vigencia_comprobada_en")
          .order("document_key").range(desde, desde + 999),
      ) ?? [];
      filas.push(...parte);
      if (parte.length < 1000) return filas;
    }
  },
  async normasFaltantes() {
    return exigir(
      await supabase.from("digemid_normas_faltantes").select("etiqueta, estado, veces_citada")
        .order("veces_citada", { ascending: false }).limit(500),
    ) ?? [];
  },
  async enlaceArchivo(ruta, bucket) {
    const { data, error } = await supabase.storage.from(bucket ? BUCKET_SUSTENTOS : BUCKET).createSignedUrl(ruta, SEGUNDOS_ENLACE);
    if (error) console.error("WEB_ENLACE_ERROR:", error.message);
    return data?.signedUrl ?? null;
  },
  async alertas(busqueda, desde, hasta) {
    let consulta = supabase.from("digemid_documentos").select(ALERTA, { count: "exact" }).eq("source_type", "alerta")
      .eq("digemid_documento_paginas.page_number", 1);
    if (busqueda) {
      // El texto se busca en el PDF oficial, no en la tabla de productos y lotes,
      // que tiene datos mal leídos.
      // Se piden alertas, no páginas: así una alerta larga no ocupa el lugar de otras.
      const halladas = exigir(
        await supabase.from("digemid_documentos").select("id, digemid_documento_paginas!inner(page_number)")
          .eq("source_type", "alerta").ilike("digemid_documento_paginas.text_content", `%${busqueda}%`)
          .order("published_date", { ascending: false, nullsFirst: false }).limit(300),
      ) ?? [];
      const ids = halladas.map((d) => d.id);
      const porNumero = `document_key.ilike."%${busqueda}%"`;
      consulta = consulta.or(ids.length ? `${porNumero},id.in.(${ids.join(",")})` : porNumero);
    }
    const { data, count, error } = await consulta
      .order("published_date", { ascending: false, nullsFirst: false }).order("document_key", { ascending: false })
      .range(desde, hasta);
    if (error) throw new Error(error.message);
    return { filas: data ?? [], total: count ?? 0 };
  },
  async alerta(clave) {
    const fila = exigir(
      await supabase.from("digemid_documentos").select(ALERTA)
        .eq("source_type", "alerta").eq("document_key", clave)
        .eq("digemid_documento_paginas.page_number", 1).maybeSingle(),
    );
    if (!fila) return null;
    const paginas = exigir(
      await supabase.from("digemid_documento_paginas").select("text_content")
        .eq("document_id", fila.id).order("page_number").limit(20),
    ) ?? [];
    return { fila, texto: paginas.map((p) => p.text_content ?? "").join("\n\n").trim() };
  },
  async normas(busqueda, estado, desde, hasta) {
    let consulta = supabase.from("digemid_normas").select(NORMA, { count: "exact" });
    if (estado) consulta = consulta.eq("estado_vigencia", estado);
    if (busqueda) consulta = consulta.or(`document_key.ilike."%${busqueda}%",titulo.ilike."%${busqueda}%"`);
    const { data, count, error } = await consulta
      .order("anio", { ascending: false, nullsFirst: false }).order("document_key").range(desde, hasta);
    if (error) throw new Error(error.message);
    return { filas: data ?? [], total: count ?? 0 };
  },
};

const administradores = (Deno.env.get("ADMIN_CHAT_IDS") ?? "").split(",").map((id) => id.trim()).filter(Boolean);

const yapeNumero = Deno.env.get("YAPE_NUMERO") ?? "";

/** Un aviso que no llega no debe impedir lo que la persona vino a hacer. */
async function avisar(chat_id: string, texto: string, teclado?: Record<string, unknown>): Promise<void> {
  try {
    const r = await fetch(`https://api.telegram.org/bot${Deno.env.get("TELEGRAM_BOT_TOKEN") ?? ""}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ chat_id, text: texto, parse_mode: "HTML", reply_markup: teclado }),
      signal: AbortSignal.timeout(8000),
    });
    if (!r.ok) console.error("WEB_AVISO_ERROR:", r.status);
  } catch (fallo) {
    // Sin el mensaje del error: puede traer la dirección, que lleva la clave del bot.
    console.error("WEB_AVISO_ERROR:", fallo instanceof Error ? fallo.name : "desconocido");
  }
}

async function avisarAdministradores(texto: string, teclado?: Record<string, unknown>): Promise<void> {
  for (const id of administradores) await avisar(id, texto, teclado);
}

const dependencias = {
  secretoSesion: await derivarSecretoSesion(claveServicio),
  clienteGoogle: CLIENTE_GOOGLE,
  origenes: ORIGENES,
  soloCuentas: EN_PRUEBA ? administradores : null,
  administradores,
  yape: yapeNumero ? { numero: yapeNumero, titular: Deno.env.get("YAPE_TITULAR") ?? "" } : null,
  avisarAdministradores,
  avisarPersona: avisar,
  datos,
  hoy: () => new Intl.DateTimeFormat("en-CA", { timeZone: "America/Lima" }).format(new Date()),
};

Deno.serve((request) => atender(request, dependencias));
