-- Datos que cada persona registra de su establecimiento en la web, y desde cuando
-- valen sus sesiones (cerrar todas = mover esa fecha a ahora).
create table if not exists digemid_web_perfil (
  telegram_chat_id text primary key,
  botica text,
  ruc text,
  direccion text,
  distrito text,
  director_tecnico text,
  colegiatura text,
  sesiones_desde timestamptz,
  actualizado_en timestamptz not null default now()
);

-- RLS sin politicas: solo service role.
alter table digemid_web_perfil enable row level security;
revoke all on digemid_web_perfil from anon, authenticated;
