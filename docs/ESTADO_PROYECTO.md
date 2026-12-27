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
- **Precios de DeepSeek** (`POES_USD_POR_MILLON_*`): verificados el
  2026-12-16 contra la página oficial; los defaults pasaron a la tarifa pico
  de deepseek-flash (0.30 entrada / 1.20 salida US$ por millón). Siguen
  siendo variables de entorno. Sí se verificó, contra datos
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

## Informe de POES (PR #139): qué entrega y cómo se opera

La revisión con IA manda al usuario un **informe PDF A4** (más una versión **HTML interactiva**).

- **Estructura:** estado general (semáforo con texto), checklist de levantamiento (A contenido, N citas,
  E estructura, R revisión incompleta) con casillas Levantada / Por confirmar / No aplica, anexo de
  referencias con URL impresa y bloque de firma del Director Técnico.
- **Cita exacta:** cada observación puede traer artículo y cita textual, pero solo si se verificaron
  literalmente contra el extracto de la norma (`verificar_cita`/`verificar_articulo`); si no, el
  informe dice «artículo no determinado con certeza». Nunca se confía en el modelo.
- **Menos ruido:** el prompt pide máx. 4 observaciones por procedimiento y el informe agrupa las
  casi idénticas (misma norma y tipo, texto ≥80 % parecido) en una fila «Aplica a POE …».
- **Historial:** `buscar_revision_anterior` encuentra la última revisión del mismo documento del chat
  (mismo nombre de fondo) y el informe marca cada observación NUEVA / PERSISTE y lista las resueltas.
  La comparación usa la huella (n.º de procedimiento, norma, tipo): es aproximada, no semántica.
- **Avance:** en el HTML, «Copiar avance» genera `/poesavance L:A-01 C:A-02 N:E-01`; pegado en el bot
  se guarda en `digemid_poes.avance` y la próxima revisión avisa «la marcaste como levantada y sigue
  apareciendo». Requiere `supabase/sql/2026_12_16_poes_avance.sql` aplicado.
- **PDF desde el servidor:** `generar_pdf_informe` (Chromium vía playwright, instalado en el workflow
  `digemid-poes-revisar-confirmados`). Si falla, se manda solo el HTML. `POES_CHROMIUM_PATH` permite
  indicar un Chromium local.
- **Enlaces:** `verificar_enlaces` oculta los que dan 404/410; 403/405/5xx se conservan.
- **Disparo inmediato:** el bot dispara los workflows de POES al subir/confirmar si existe el secreto
  `GH_DISPATCH_TOKEN` (token fine-grained, *Actions: Read and write*, solo este repo).


## Informe de POES como hoja de levantamiento (guía para el usuario)

- La IA ahora devuelve por observación: página exacta del POES (validada dentro del rango del procedimiento), qué dice el POES, qué corregir, redacción propuesta y hasta 3 documentos de sustento. Son sugerencias, no citas: la cita y el artículo siguen verificándose literalmente contra la norma.
- El informe se ordena como un acta de supervisión: ruta de actualización por página, tarjetas (qué dice su POES / qué exige la norma / qué hacer / documentos que lo sustentan), plazo sugerido por prioridad (propuesta interna, no oficial), expediente de sustento consolidado y anexo de normas.
- Reportes guardados antes de este cambio siguen renderizando (los bloques sin datos se omiten).
- No es un formato oficial de DIRIS/DIGEMID; es una estructura inspirada en las actas de inspección (hallazgo, criterio, acción, evidencia).


## Manuales sin códigos de POE y cola de normas faltantes

- **Formato no reconocido:** si el manual no usa códigos "POE-xx / página n de m", el análisis ya no se queda sin revisar: lo divide en secciones por títulos "PROCEDIMIENTO ..." (o por bloques de 4 páginas) y la IA revisa cada sección. Las observaciones se etiquetan "Sección NNN". No se verifica completitud ni índice en esos manuales (se avisa).
- **Estado honesto:** si no se revisó el contenido de ningún procedimiento, el informe dice "REVISIÓN INCOMPLETA" y lo explica, en vez de "Observado" con 0 observaciones de contenido.
- **Cola de normas faltantes:** cada análisis registra en `digemid_normas_faltantes` las normas citadas que no están en `digemid_normas` (cuántas veces y en qué POES). `/normasfaltantes` (admin) las lista de más a menos citada; `/normasfaltantes descartar LEY 26842` saca una que no corresponde. Cuando la norma ya existe en la base, pasa sola a "cargada" en el siguiente análisis.
- Migración: `supabase/sql/2026_12_17_poes_normas_faltantes.sql` (debe aplicarse antes de usar el comando; el análisis no falla si falta, solo no registra).
- Pendiente: matriz de requisitos por tipo de establecimiento (modelo de comparación explícito, validado por un químico farmacéutico).


## Matriz de requisitos para POES (en construcción) y diagnóstico del disparo

- **Modelo de comparación:** hasta ahora la IA compara cada procedimiento contra las 8 páginas de normas más parecidas (búsqueda de texto), sin un modelo explícito. La matriz lo reemplaza: requisitos por tipo de establecimiento, cada uno con norma, artículo y **cita literal verificada** contra el texto de la página de la norma (`agents/poes_requisitos.py`).
- **Flujo:** `scripts/poes_requisitos_generar.py` (workflow manual `digemid-poes-requisitos-generar.yml`, gasta DeepSeek) crea **borradores** en `digemid_poes_requisitos` (migración `supabase/sql/2026_12_17_poes_requisitos.sql`). Solo una persona (idealmente un químico farmacéutico) los pasa a `validado`; solo los validados se usarán para revisar POES. Re-correr es seguro (huella única).
- **Huecos de fuentes detectados (2026-12-17):** `DS-014-2011-SA` figura en la base con 0 páginas de texto, y `RM-554-2022-MINSA` solo trae 4 páginas (la resolución, no el anexo del Manual de Buenas Prácticas de Oficina Farmacéutica). 52 de 350 normas no tienen texto. El generador omite y reporta las normas con texto insuficiente en vez de inventar. Hay que cargar esos PDF completos.
- **Pendiente de la matriz:** validación por Telegram (`/requisitos`) y usar los requisitos validados en `revisar_poes` (cobertura por requisito).
- **Disparo inmediato:** `/poesdiagnostico` (admin) comprueba, sin lanzar nada, si existe `GH_DISPATCH_TOKEN` y si GitHub lo acepta. Si falta, el bot avisa al usuario que el análisis queda en cola.


## Matriz de requisitos: validación por Telegram y generación semanal

- `/requisitos` (admin): muestra uno por uno los borradores con tema, requisito, norma, artículo, página y cita textual, con botones Validar / Descartar / Saltar (`req:validar|descartar|saltar:<id>`). Solo los `validado` se usarán para revisar POES.
- `digemid-poes-requisitos-generar.yml` corre cada lunes y a mano: genera borradores solo para normas **sin requisitos aún** (`--forzar` para regenerar) y avisa por Telegram al administrador cuántos hay por validar y qué normas no tienen texto suficiente (con la instrucción `/normapdf CLAVE`). Usa los secretos `TELEGRAM_BOT_TOKEN` y `TELEGRAM_ADMIN_CHAT_ID`.
- **Fuentes (diagnóstico 2026-12-17):** `DS-014-2011-SA` tiene `pdf_url` de DIGEMID pero nunca se descargó a Drive (`has_file=false`, solo manifest): falta correr `digemid-normativa-pdf-download` en modo `apply` y luego `digemid-normativa-text-extraction`. `RM-554-2022-MINSA` ya tiene el PDF del anexo (`pdf_original:documento_tecnico_anexo`) pero solo se extrajo el texto de la resolución (4 páginas): falta extraer el anexo (el Manual de Buenas Prácticas de Oficina Farmacéutica). Ambos flujos escriben en producción, por eso van en `apply` solo con autorización.
- **Siguiente etapa:** usar los requisitos validados al revisar un POES (cobertura: cubre / parcial / falta, con cita literal del POES verificada) y convertir los faltantes en observaciones del informe.

### Filtro de definiciones en la matriz de requisitos

El generador descarta como requisito (a) definiciones de glosario ("Término. - Es el conjunto de…"), (b) citas de menos de 6 palabras y (c) títulos en MAYÚSCULAS. Las preguntas de autoinspección y los POE exigidos se conservan. Consulta SQL equivalente para limpiar borradores (nunca toca `validado`):

```sql
delete from digemid_poes_requisitos
where estado = 'borrador'
  and (cita ~ '^\s*[^.\n]{2,70}\.\s*[-–—]\s+\S'
       or array_length(regexp_split_to_array(btrim(cita), '\s+'), 1) < 6
       or (cita = upper(cita) and cita <> lower(cita)));
```
Previsualización: se borran 20 (RM-1053: 4, RM-554: 16) y quedan 208.

### Revisión de POES contra la matriz de requisitos validados

`revisar_poes(..., requisitos=[...])` (`agents/poes_revision_ia.py`): por cada procedimiento elige hasta 6 requisitos **validados** parecidos (palabras en común) y hace una segunda consulta a la IA para marcar cada uno como cubre / parcial / falta. Solo `parcial` y `falta` pasan al informe como observaciones; norma, artículo y cita salen del requisito aprobado de la matriz (no del modelo) y los ids desconocidos se descartan. `scripts/poes_revisar_confirmados.py` lee los requisitos con `estado='validado'`; si no hay ninguno o falla la lectura, la revisión sigue como antes. Costo: hasta una consulta adicional a DeepSeek por procedimiento (la cotización aún no la incluye).

### `/chequeo` (solo admin)

Panel de solo lectura en Telegram: normas sin texto (con PDF por extraer / sin PDF), páginas esperando OCR, calidad baja y tablas sin verificar, derogaciones sin analizar, normas citadas por POES que no están registradas, estado de la matriz de requisitos y un nivel de confianza (alto/medio/bajo) para las consultas con IA (según % de páginas de calidad alta y normas sin texto) y para la revisión de POES (según requisitos validados). Sugiere el siguiente paso.

### Etiqueta de confianza (consultas con IA e informe de POES)

- `supabase/functions/_shared/confianza.ts`: calcula con código (no con el modelo) el nivel ALTA/MEDIA/BAJA de una respuesta a partir de las páginas usadas: vigencia de la norma (derogada/suspendida = baja; parcial o desconocida = media), calidad de la transcripción, OCR sin revisar, tablas y fórmulas; el peor caso manda y una página revisada a mano no penaliza. Se anexa a las respuestas de `/consulta` en Telegram (vía `consulta_runtime.ts`) y de WhatsApp, junto con un descargo: mide fidelidad del texto y vigencia, no garantiza la interpretación.
- Informe de POES: cada observación lleva «Confianza ALTA/MEDIA/BAJA» (`calcular_confianza`): sin cita literal verificada, norma fuera de la base o no vigente = BAJA; cita verificada en norma vigente = MEDIA; además requisito validado por una persona = ALTA. Si el requisito solo lo revisó una IA (`validado_por` no es un chat_id), queda en MEDIA y el informe lo dice. Las observaciones nacidas de la matriz llevan `origen="requisito_validado"` y `validado_por_persona`.

### Drive: subir con OAuth de usuario (evita `storageQuotaExceeded`)

Una cuenta de servicio con Gmail personal no tiene cuota propia: los archivos que sube quedan a su nombre y Drive responde `403 storageQuotaExceeded` (los workflows de descarga terminaban en verde sin guardar el PDF). `scripts/google_drive_auth.py` ahora prefiere OAuth de usuario si existen los secretos `GOOGLE_OAUTH_CLIENT_ID`, `GOOGLE_OAUTH_CLIENT_SECRET` y `GOOGLE_OAUTH_REFRESH_TOKEN`; así los PDF usan el espacio de la persona dueña de la carpeta. Sin esos secretos sigue la cuenta de servicio. El refresh token no vence si el proyecto de Google Cloud está publicado «En producción» (en «Testing» vence a los 7 días, que fue la causa del fallo anterior).

Cómo obtener los tres valores desde el celular (cuenta dueña de la carpeta): Google Cloud Console → APIs y servicios → Pantalla de consentimiento → «Publicar aplicación»; Credenciales → crear ID de cliente OAuth (tipo «Aplicación web», URI de redirección `https://developers.google.com/oauthplayground`); en developers.google.com/oauthplayground → engranaje → «Use your own OAuth credentials» → autorizar el alcance `https://www.googleapis.com/auth/drive` → «Exchange authorization code for tokens» → copiar el Refresh token. Guardar los tres como secretos de GitHub Actions.

Los secretos antiguos `GOOGLE_OAUTH_CLIENT_JSON` + `GOOGLE_OAUTH_TOKEN_JSON` también se aceptan. Al crear el cliente de Drive se comprueba el refresh token; si está vencido o revocado (típico en proyectos en «Testing») se imprime un aviso en el log y se cae a la cuenta de servicio. Si el log de un workflow muestra «el permiso OAuth de usuario no sirve», hay que generar un token nuevo (y publicar el proyecto «En producción» para que no vuelva a vencer).
