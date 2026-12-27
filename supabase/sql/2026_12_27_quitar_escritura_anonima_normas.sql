-- PENDIENTE DE APLICAR (requiere aprobacion: cambia permisos en produccion).
--
-- Dos politicas dejan que cualquiera con la clave publica (anon) del proyecto
-- MODIFIQUE las normas y el texto de sus paginas, que es la fuente que citan las
-- respuestas con IA. El bot y los scripts de este repo usan el service role, que
-- no pasa por RLS. La lectura anonima no se toca.
drop policy if exists "anon update normas" on public.digemid_normas;
drop policy if exists "anon update paginas" on public.digemid_norma_paginas;
revoke update on public.digemid_normas, public.digemid_norma_paginas from anon;
