# Estado: integración de POES a Telegram (FASE A)

Documento de retoma de contexto. Si empiezas una conversación nueva con
Claude, pégale el prompt de la sección "Prompt para retomar" al final de
este archivo — con eso y este documento no necesita releer todo el
historial del chat anterior.

## Dónde está el trabajo

- Rama: `claude/table-semantics-legal-traceability-8m2whg` (NO está en
  `main` todavía — nada de esto corre en producción hasta que se haga
  merge/PR).
- Últimos commits relevantes en esa rama:
  - `Merge origin/main: integra mime_type fix, migracion a service account y nueva suite de consulta/revision`
  - `feat(poes): conecta el analizador de POES a Telegram (FASE A)`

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

**Tests:** 545/545 Python pasan. La suite de Deno (TypeScript) NO se pudo
correr en el sandbox de esa sesión (bloquea `deno.land`); se revisó el
diff de `index.ts` a mano. Recomendado correr la suite de Deno en CI antes
de confiar en esto en producción.

## Pendiente / a decidir

- **No se ha abierto PR ni se hizo merge a `main`.** Nada de esto está
  desplegado. Falta decidir: ¿merge directo, o PR para revisión?
- **Precios de DeepSeek** en `scripts/poes_integracion.py`
  (`POES_USD_POR_MILLON_*`) son un estimado, no verificado en vivo contra
  la página de precios del proveedor — revisar antes de lanzar (son
  variables de entorno, no requieren cambio de código).
- **Advisory de Supabase**: RLS deshabilitado en las tablas nuevas de POES
  — es el mismo patrón que ya usan otras tablas de "pendientes" del
  proyecto (el service role key las bypassea), no se tocó. Decisión del
  dueño del producto si se quiere endurecer.
- **FASE B (no empezada)**: construir el chatbot web (propuesto:
  Next.js + Vercel AI SDK + Supabase Auth). Solo quedó como propuesta, sin
  aprobar ni iniciar.
- **Dos brechas pendientes en `/consulta`** (detectadas en revisión previa,
  no corregidas todavía):
  1. `confidence_score`/`ai_reasoning` de `digemid_norma_relaciones` no se
     muestran en el prompt que recibe la IA.
  2. El contexto de relaciones normativas (vigencia/derogación) solo se
     incluye cuando la consulta es por identidad exacta de norma, no en
     la ruta temática/genérica de búsqueda.

## Cómo verificar que todo sigue consistente

```bash
git fetch origin claude/table-semantics-legal-traceability-8m2whg
git log --oneline -5 origin/claude/table-semantics-legal-traceability-8m2whg
python -m unittest discover -s tests -p "test_*.py"   # debe dar 545+ OK
```

## Prompt para retomar en un chat nuevo

Copia y pega esto al abrir una conversación nueva:

> Estoy retomando el proyecto RegAlert DIGEMID (repo
> `edwinvqm38-commits/regalert-digemid`). Lee
> `docs/ESTADO_POES_FASE_A.md` en la rama
> `claude/table-semantics-legal-traceability-8m2whg` para ver en qué
> quedamos (integración de POES a Telegram, FASE A, ya implementada y
> pusheada mas no mergeada a main). Dime qué falta antes de poder usarla
> en producción y qué decisiones tengo pendientes.
