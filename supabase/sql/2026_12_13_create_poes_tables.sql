-- FASE A (integracion de POES a Telegram): registro de POES por usuario.
--
-- El analisis en si (agents/poes_analisis.py, poes_costo.py, poes_revision_ia.py)
-- ya existia, probado, desde el PR #136 -pero sin ningun lugar donde guardar
-- el POES de cada usuario ni su resultado. Esta migracion agrega exactamente
-- eso, sin tocar el analisis.

-- Mismo patron que digemid_normapdf_pendientes: recuerda que un chat_id dijo
-- "/poes" y esta esperando que mande el PDF, con una expiracion corta para
-- no dejar "atado" un archivo futuro por error.
create table if not exists digemid_poes_pendientes (
  chat_id text primary key,
  expira_en timestamptz not null,
  created_at timestamptz not null default now()
);

create table if not exists digemid_poes (
  id uuid primary key default gen_random_uuid(),
  chat_id text not null,
  file_name text not null,
  storage_path text not null,
  estado text not null default 'pendiente_analisis'
    check (estado in (
      'pendiente_analisis', 'cotizado', 'confirmado_ia', 'revisado', 'cancelado', 'error'
    )),
  total_paginas int,
  -- Titulos de los procedimientos ya detectados (lista de texto). Se guarda
  -- para poder preguntar despues "¿esta norma nueva obliga a agregar un
  -- procedimiento que no tienes?" sin tener que re-extraer el PDF cada vez.
  procedimiento_titulos jsonb not null default '[]'::jsonb,
  -- Texto por pagina ya extraido (agents/pdf_extract.extract_pdf) y los
  -- datos minimos de cada ProcedimientoPoes detectado -se guardan para que
  -- la revision con IA (paso separado, el usuario paga/confirma aparte) no
  -- tenga que volver a correr OCR sobre el mismo PDF.
  paginas_texto jsonb,
  procedimientos_meta jsonb,
  reporte_mecanico jsonb,
  reporte_mecanico_texto text,
  cotizacion jsonb,
  reporte_ia jsonb,
  reporte_ia_texto text,
  ultima_revision_ia_en timestamptz,
  error_mensaje text,
  created_at timestamptz not null default now(),
  updated_at timestamptz not null default now()
);

create index if not exists idx_digemid_poes_chat_id on digemid_poes (chat_id);
create index if not exists idx_digemid_poes_estado on digemid_poes (estado);

comment on table digemid_poes is
  'POES (manual de procedimientos) registrado por un usuario via Telegram. El analisis mecanico (agents/poes_analisis.py) es gratis e inmediato; la revision con IA (agents/poes_revision_ia.py) requiere confirmacion explicita del usuario tras ver la cotizacion (agents/poes_costo.py). Ambos son ORIENTATIVOS: el Director Tecnico valida.';
