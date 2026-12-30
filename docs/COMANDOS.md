# Wiki de comandos de Telegram

También disponible en el bot con `/comandos` (número o palabra para filtrar, p. ej. `/comandos poes`). Lo que ve cada persona depende de si es administrador.

Flujo típico de POES: `/poes` (subir PDF) → análisis y cotización → confirmar → informe PDF/HTML → `/poesavance`. Para el administrador: `/chequeo` → cargar lo que falta (`/normapdf`) → `/requisitos` (validar) → los POES se revisan contra esos requisitos.

## Alertas

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/ultimas` | Últimas alertas registradas. | Para ver qué hay nuevo. |
| `/hoy` | Alertas publicadas hoy. | Revisión diaria. |
| `/semana` | Alertas de esta semana. | Resumen semanal. |
| `/mes` | Alertas de este mes. | Resumen mensual. |
| `/recientes` | Alertas registradas recientemente (aunque se publicaron antes). | Cuando no ves algo que esperabas en /hoy. |
| `/buscar palabra` | Busca alertas por palabra clave. | Ej.: /buscar psicotrópicos |
| `/detalle N` | Abre una alerta por su número. | Cuando una lista te muestra el número. |

## Normas e IA

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/normas` | Últimas leyes, reglamentos y decretos registrados. | Para ver normas nuevas. |
| `/norma CLAVE` | Ficha y estado de una norma. Ej.: /norma RM-554-2022-MINSA | Para saber si está vigente y qué dice. |
| `/consulta pregunta` | Pregunta con IA; responde citando la norma o alerta fuente. | Dudas normativas. Solo cita lo que está en la base. |

## POES (manuales)

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/poes` | Instrucciones para subir tu POES en PDF y recibir el análisis. | Inicio de todo el flujo: análisis, cotización, revisión con IA, informe. |
| `/poesavance` | Guarda el avance del checklist del informe. | Después de marcar casillas en el HTML con «Copiar avance». |

## Cuenta

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/suscribirme` | Solicita activar un plan pagado. | Para contratar. |
| `/pague` | Reporta tu código de operación Yape. | Después de pagar. |
| `/registrarme` | Registra el nombre de tu cuenta. | Primera vez. |
| `/miperfil` | Tu nombre y estado de plan. | Para ver si tu plan sigue activo. |

## Ayuda

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/start` | Bienvenida. |  |
| `/menu` | Menú principal con botones. | Para volver al inicio. |
| `/ayuda` | Guía larga de comandos. |  |
| `/comandos [grupo]` | Esta wiki: para qué sirve cada comando. | Cuando no recuerdas un comando. |

## Admin · usuarios y cobros

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/web` | Código para entrar a la página web (en prueba, solo administradores). | Para ver tus documentos desde la computadora. |
| `/activar chat_id [nivel dias pago]` | Activa un plan pagado (sin datos, muestra botones). | Tras confirmar un pago. |
| `/desactivar chat_id` | Cancela la suscripción. |  |
| `/usuarios` | Resumen de usuarios por estado y nivel. |  |
| `/membresias` | Lista completa de suscripciones. |  |
| `/directorio` | Usuarios por estado, con recordatorio. | Para cobrar renovaciones. |
| `/ingresos` | Ingresos del mes por plan. |  |
| `/invitar` | Genera una invitación para un usuario nuevo. |  |
| `/renombrar` | Cambia el nombre de un usuario. |  |
| `/gratis` | Acceso gratis permanente a un usuario. |  |
| `/pagosyape` | Suma los pagos Yape reportados este mes. |  |
| `/saldodeepseek` | Saldo de la API de DeepSeek. | Antes de lotes grandes de revisión con IA. |

## Admin · base de normas

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/normaextraer [CLAVE]` | Lanza la extracción de texto y OCR de normas pendientes (hasta 5 por vez). | Cuando /chequeo muestra normas sin texto u OCR pendiente. |
| `/chequeo` | Qué falta o necesita revisión y nivel de confianza de la IA y de POES. | Empieza aquí: te dice el siguiente paso. |
| `/normassinpdf` | Normas sin PDF confirmado. | Para saber qué PDF subir. |
| `/normapdf CLAVE` | Instrucciones para subir el PDF de una norma. | Cuando falta el PDF o hay que reemplazarlo. |
| `/normaestado [CLAVE]` | Fidelidad del texto (global o de una norma). | Para decidir si fiarse de una norma. |
| `/normasrevisar` | Páginas de calidad muy baja por corregir. |  |
| `/tablasrevisar` | Tablas sin verificar. |  |
| `/revision` | Bandeja guiada de revisión documental. | Corregir páginas con ayuda de ChatGPT. |
| `/guia` | Guía rápida del flujo de revisión. |  |
| `/normavigencia CLAVE` | Trazabilidad de vigencia de una norma. |  |
| `/derogacionespendientes [CLAVE]` | Derogaciones/modificaciones detectadas por IA por confirmar (de 15 en 15; con CLAVE, solo las que afectan a esa norma). | Antes de revisar una norma: ej. `/derogacionespendientes DS-014-2011-SA`. |
| `/reportenormas` | Reporte maestro HTML de todas las normas. |  |

## Admin · POES y requisitos

| Comando | Qué hace | Cuándo usarlo |
|---|---|---|
| `/requisitos` | Valida requisitos de la matriz uno por uno (validar/descartar/saltar). | Solo los validados se usan en la revisión de POES. |
| `/requisitosexportar [CLAVE] [forzar]` | Manda un paquete por norma (prompt + PDF + un solo TXT) para que ChatGPT lo revise. | Para validar rápido: sube el TXT y el PDF a ChatGPT con el prompt y reenvía aquí el archivo _REVISADO que te devuelve; luego confirma el lote. No deja revisar ni validar una norma que aún tenga modificaciones sin confirmar (`/derogacionespendientes`) o modificatorias sin texto. |
| `/normasfaltantes [descartar ETIQUETA]` | Normas citadas por POES que no están en la base. | Para saber qué cargar; descartar las que no corresponden. |
| `/poesdiagnostico` | Comprueba que el disparo inmediato del análisis funciona. | Si un POES demora en procesarse. |
| `/actualizarcomandos` | Refresca el menú de comandos de Telegram. | Después de agregar comandos. |
