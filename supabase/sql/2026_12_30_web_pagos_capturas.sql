-- Capturas de Yape de cada pago (la del cliente y la del administrador) y la vista
-- con que el panel busca y filtra pagos.
create table if not exists digemid_pagos_capturas (
  pago_id uuid not null references digemid_pagos_yape (id) on delete cascade,
  origen text not null check (origen in ('cliente', 'admin')),
  ruta text not null unique,
  bytes integer not null check (bytes > 0),
  creado_en timestamptz not null default now(),
  primary key (pago_id, origen)
);

-- RLS sin politicas: solo service role.
alter table digemid_pagos_capturas enable row level security;
revoke all on digemid_pagos_capturas from anon, authenticated;

insert into storage.buckets (id, name, public, file_size_limit, allowed_mime_types)
values ('pagos-capturas', 'pagos-capturas', false, 5242880, array['image/jpeg'])
on conflict (id) do nothing;

create or replace view digemid_web_pagos_v with (security_invoker = true) as
select p.id, p.chat_id, p.nivel, p.monto_esperado, p.codigo_operacion, p.estado, p.creado_at, p.confirmado_at,
  u.nombre, u.telefono,
  exists (select 1 from digemid_pagos_capturas c where c.pago_id = p.id and c.origen = 'cliente') as captura_cliente,
  exists (select 1 from digemid_pagos_capturas c where c.pago_id = p.id and c.origen = 'admin') as captura_admin
from digemid_pagos_yape p
left join digemid_bot_usuarios u on u.telegram_chat_id = p.chat_id;

revoke all on digemid_web_pagos_v from anon, authenticated;
