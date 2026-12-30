-- Panel de administrador de la web: llaves de acceso (huella o PIN), retos de un
-- solo uso, registro de cambios y lista de usuarios con la situación de su plan.
create table if not exists digemid_web_llaves (
  id text primary key,
  telegram_chat_id text not null,
  clave_publica text not null,
  contador bigint not null default 0,
  transportes text[] not null default '{}',
  nombre text not null,
  creado_en timestamptz not null default now(),
  usado_en timestamptz
);
create index if not exists digemid_web_llaves_chat on digemid_web_llaves (telegram_chat_id);

create table if not exists digemid_web_retos (
  telegram_chat_id text primary key,
  reto text not null,
  expira_en timestamptz not null
);

create table if not exists digemid_web_admin_registro (
  id bigint generated always as identity primary key,
  telegram_chat_id text not null,
  accion text not null,
  creado_en timestamptz not null default now()
);

-- La situación se calcula igual que en el bot: el día de fecha_fin cuenta, en hora
-- de Lima, y la prueba dura 5 días.
create or replace view digemid_web_usuarios_v with (security_invoker = true) as
select u.telegram_chat_id, u.nombre, u.username, u.telefono, u.created_at, u.last_seen_at,
  p.botica, p.ruc, s.nivel, s.fecha_inicio, s.fecha_fin,
  case
    when s.estado = 'activo' and s.nivel <> 'gratis' and (s.fecha_fin is null or s.fecha_fin >= h.hoy)
      then case when s.fecha_fin <= h.hoy + 5 then 'por_vencer' else 'activo' end
    when u.plan_gratis_legado then 'cortesia'
    when u.prueba_estado = 'activa' and (u.prueba_inicio is null or u.prueba_inicio > now() - interval '5 days') then 'prueba'
    when s.nivel <> 'gratis' then 'vencido'
    else 'sin_plan'
  end as situacion
from digemid_bot_usuarios u
cross join (select (now() at time zone 'America/Lima')::date as hoy) h
left join digemid_suscripciones s on s.telegram_chat_id = u.telegram_chat_id
left join digemid_web_perfil p on p.telegram_chat_id = u.telegram_chat_id
where u.telegram_chat_id not like '-%';

-- RLS sin politicas: solo service role.
alter table digemid_web_llaves enable row level security;
alter table digemid_web_retos enable row level security;
alter table digemid_web_admin_registro enable row level security;
revoke all on digemid_web_llaves, digemid_web_retos, digemid_web_admin_registro, digemid_web_usuarios_v from anon, authenticated;
