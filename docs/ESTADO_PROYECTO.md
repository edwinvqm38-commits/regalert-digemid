# Estado: POES en Telegram + 2 brechas de /consulta cerradas

Documento de retoma de contexto. Si empiezas una conversación nueva con
Claude, pégale el prompt de la sección "Prompt para retomar" al final de
este archivo — con eso y este documento no necesita releer todo el
historial del chat anterior.

**IMPORTANTE — posible trabajo en paralelo:** el 2026-12-13 hubo DOS
sesiones de Claude distintas escribiendo a esta misma rama al mismo tiempo
(`session_01LFQXqCNuSZkFMfGx97Y73C` y `session_01QTMLcS74L1VETKmghv97Mr` —
esta última corrigió HTML sin escapar en mensajes de Telegram y habilitó
RLS en las tablas de POES). Se fusionaron sin conflictos, pero si tienes
más de una conversación de Claude abierta trabajando en este repo, revisa
`git log` antes de asumir que esta es la única fuente de cambios.

## Dónde está el trabajo

- Rama: `claude/table-semantics-legal-traceability-8m2whg` (NO está en
  `main` todavía — nada de esto corre en producción hasta que se haga
  merge/PR).
- Últimos commits relevantes en esa rama (más reciente primero):
  - `fix(telegram-bot): select literal tambien en las 2 queries nuevas de relaciones`
  - `fix(poes): escapa HTML en mensajes de Telegram y habilita RLS en tablas de POES` (sesión paralela)
  - `fix(telegram-bot): select literal en relaciones de vigencia para que Deno infiera los tipos` (sesión paralela)
  - `fix(consulta): cierra las 2 brechas de contexto normativo en /consulta`
  - `docs: agrega documento de estado/retoma para la FASE A de POES`
  - `feat(poes): conecta el analizador de POES a Telegram (FASE A)`
  - `Merge origin/main: integra mime_type fix, migracion a service account y nueva suite de consulta/revision`

## Qué se hizo (FASE A, completa)

El analizador de POES (`agents/poes_analisis.py`, `poes_costo.py`,
`poes_revision_ia.py`, ya existía del PR #136) estaba probado pero
desconectado de todo. Esta fase lo conecta de punta a punta:

1. **Supabase (ya aplicado en producción, proyecto `DIGEMID_BOT`):**
   - Tablas `digemid_poes_pendientes` y `digemid_poes`
     (`supabase/sql/2026_12_13_create_poes_tables.sql`).
   - Bucket privado `poes-usuarios` en Storage.
2. **`scripts/poes_integracion.py`**: único lugar con las implementaciones
   reales que los módulos de `agents/` reciben inyectadas (búsqueda de
   normas contra el mismo RPC de `/consulta`, llamada real a DeepSeek,
   relaciones normativas recientes, envío a Telegram por chat_id
   arbitrario).
3. **Tres scripts + sus workflows de GitHub Actions** (`.github/workflows/digemid-poes-*.yml`):
   - `scripts/poes_analizar_pendientes.py` — análisis mecánico + cotización,
     gratis, cada 15 min.
   - `scripts/poes_revisar_confirmados.py` — revisión con IA, solo después
     de que el usuario confirma el precio, cada 15 min.
   - `scripts/poes_detectar_impacto_normas_nuevas.py` — monitoreo diario:
     ¿una norma confirmada hoy obliga a actualizar un POES ya revisado?
4. **`supabase/functions/telegram-bot/index.ts`**: comando `/poes` (sin
   gate de admin), carve-out en el manejador de documentos para aceptar el
   PDF de CUALQUIER usuario con intención pendiente, y botones
   `poes:confirmar:`/`poes:cancelar:`.

Nunca se gasta en IA sin que el usuario vea el precio primero y confirme.

**Tests (FASE A, al momento de escribirse):** 545/545 Python pasan. La
suite de Deno no se pudo correr en ese momento (se creía bloqueado
`deno.land`). Esto cambió — ver más abajo.

## Las 2 brechas de /consulta — YA CERRADAS

En la revisión que originó FASE A se habían detectado 2 brechas en
`/consulta` (Telegram), ya corregidas en el commit
`fix(consulta): cierra las 2 brechas de contexto normativo en /consulta`:

1. `confidence_score`/`ai_reasoning` de `digemid_norma_relaciones` no
   llegaban al prompt del modelo — una relación aún sin confirmar por un
   humano se presentaba igual que una ya confirmada. Corregido en
   `formatRelacionesComoContexto` (`index.ts`).
2. El contexto de relaciones normativas (deroga/modifica) solo se incluía
   en la ruta de identidad exacta de una norma, nunca en la ruta
   temática/genérica de búsqueda — una norma derogada podía citarse ahí
   sin aviso. Corregido con `getRelacionesTematicas`, nueva dependencia
   opcional de `ConsultaRuntimeDependencies` (`consulta_runtime.ts` +
   implementación real en `index.ts`).

**Descubrimiento importante sobre cómo validar TypeScript en este sandbox:**
`index.ts` en sí no se puede tipar/testear aquí porque importa
`https://deno.land/std@0.224.0/http/server.ts` directo y ese host está
bloqueado. PERO los módulos de los que depende la lógica real de
`/consulta` (`consulta_runtime.ts`, `consulta_safety.ts`,
`consulta_retrieval.ts`, `norm_identity.ts`, `consulta_intent.ts`, y sus
`*.test.ts`) NO importan nada remoto — solo node built-ins y archivos
relativos — así que SÍ corren con `deno check`/`deno test` instalando deno
vía `npm install -g deno` (el registro de npm sí está permitido, aunque
`deno.land` no). 241/241 tests de Deno pasan (88 en
`consulta_runtime_safety.test.ts`, 5 nuevos cubriendo esta brecha). Para
cualquier cambio futuro en esos módulos, usar Deno real, no solo revisión
manual.

## Pendiente / a decidir

- **No se ha abierto PR ni se hizo merge a `main`.** Nada de esto está
  desplegado. Falta decidir: ¿merge directo, o PR para revisión?
- **Precios de DeepSeek** en `scripts/poes_integracion.py`
  (`POES_USD_POR_MILLON_*`) son un estimado, no verificado en vivo contra
  la página de precios del proveedor (`api-docs.deepseek.com` también está
  bloqueado desde este sandbox) — revisar antes de lanzar (son variables
  de entorno, no requieren cambio de código). Sí se verificó, contra datos
  reales de `digemid_bot_consultas`, que el nombre de modelo
  `"deepseek-chat"` sigue funcionando en producción (respuestas `status:
  "ok"` el 2026-12-07) — la idea de que fue retirado en julio 2026
  (encontrada por WebSearch) no aplica aquí.
- **RLS en tablas de POES**: la sesión paralela ya lo resolvió (ver
  `supabase/sql/2026_12_13_enable_rls_poes.sql`, habilitado sin políticas
  — ya no es un pendiente).
- **FASE B (no empezada)**: construir el chatbot web (propuesto:
  Next.js + Vercel AI SDK + Supabase Auth). Solo quedó como propuesta, sin
  aprobar ni iniciar.

## Cómo verificar que todo sigue consistente

```bash
git fetch origin claude/table-semantics-legal-traceability-8m2whg
git log --oneline -8 origin/claude/table-semantics-legal-traceability-8m2whg
python -m unittest discover -s tests -p "test_*.py"   # debe dar 547+ OK

# Deno SÍ corre aquí para los módulos sin imports remotos (ver arriba):
npm install -g deno   # si deno no está instalado
cd supabase/functions/telegram-bot
deno test --allow-read --allow-net   # debe dar 241+ OK
```

## Prompt para retomar en un chat nuevo

Copia y pega esto al abrir una conversación nueva:

> Estoy retomando el proyecto RegAlert DIGEMID (repo
> `edwinvqm38-commits/regalert-digemid`). Lee
> `docs/ESTADO_PROYECTO.md` en la rama
> `claude/table-semantics-legal-traceability-8m2whg` para ver en qué
> quedamos (integración de POES a Telegram ya implementada, mas las 2
> brechas de /consulta que estaban pendientes, ya cerradas — todo pusheado
> pero NO mergeado a main). Revisa primero si hay commits nuevos en esa
> rama que no estén descritos en el documento (puede haber otra
> conversación mía trabajando en paralelo). Dime qué falta antes de poder
> usar esto en producción y qué decisiones tengo pendientes.
