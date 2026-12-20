-- PLAN DE CORRECCION (preparado, NO ejecutado). Revisar antes de aplicar.
-- Problema: tres registros de normas tienen el PDF/identidad equivocados:
--   * clave DS-118-2019  -> su texto es en realidad el DS-016-2019-SA (modifica el Reglamento de Establecimientos Farmaceuticos, 29-jun-2019)
--   * clave DS-16-2019   -> su texto es el DS-016-2019-MIMP (reglamento de ajustes razonables, 25-ago-2019)
--   * clave DS-10-2015   -> su PDF es copia del de DS-9-2015 (3 paginas identicas); falta el PDF real del DS-010-2015-SA
-- Todo en una transaccion. Es reversible con los valores "antes" anotados abajo.

begin;

-- 1) Liberar la clave DS-16-2019: ese registro es el DS-016-2019-MIMP.
--    ANTES: document_key='DS-16-2019', titulo='Decreto Supremo N° 016-2019-SA'
update digemid_normas
set document_key = 'DS-16-2019-MIMP',
    titulo       = 'Decreto Supremo N° 016-2019-MIMP',
    updated_at   = now()
where id = '0b82c405-9997-439c-99a5-cabab7ed3788' and document_key = 'DS-16-2019';

update digemid_norma_relaciones
set norma_origen_document_key = 'DS-16-2019-MIMP'
where norma_origen_id = '0b82c405-9997-439c-99a5-cabab7ed3788';

-- 2) El registro DS-118-2019 es en realidad el DS-016-2019-SA.
--    ANTES: document_key='DS-118-2019', titulo='Decreto Supremo N° 118-2019-PCM', numero='118', fecha_publicacion=null
update digemid_normas
set document_key      = 'DS-16-2019',
    titulo            = 'Decreto Supremo N° 016-2019-SA',
    numero            = '16',
    fecha_publicacion = '2019-06-29',
    updated_at        = now()
where id = 'f3290971-c4bb-47a5-9b91-f52a1c0f874f' and document_key = 'DS-118-2019';

update digemid_norma_relaciones
set norma_origen_document_key = 'DS-16-2019'
where norma_origen_id = 'f3290971-c4bb-47a5-9b91-f52a1c0f874f';

-- 3) DS-10-2015: quitar el texto duplicado (es el del DS-9-2015) y marcarlo como "falta PDF".
--    ANTES: pdf_url=.../DS_009-2015.pdf, file_storage_path='normas/DS-10-2015/DS-10-2015.pdf', process_status='text_extracted', 4 paginas
delete from digemid_norma_paginas where norma_id = '0f1bbfad-7304-47fc-a3a6-40dac7ac683a';
update digemid_normas
set pdf_url = null, file_storage_path = null, process_status = 'pdf_incorrecto', updated_at = now()
where id = '0f1bbfad-7304-47fc-a3a6-40dac7ac683a' and document_key = 'DS-10-2015';

-- Verificacion antes de COMMIT:
--   select document_key, titulo from digemid_normas where document_key in ('DS-16-2019','DS-16-2019-MIMP','DS-118-2019','DS-10-2015');
--   (esperado: DS-16-2019 = DS-016-2019-SA; DS-16-2019-MIMP existe; DS-118-2019 ya no existe)
commit;

-- Despues (lo haces tu desde Telegram):
--   /derogacionespendientes DS-014-2011-SA   -> confirmar la de DS-16-2019 (antes DS-118-2019); rechazar las dos de DS-10-2015.
--   /normapdf DS-10-2015                    -> subir el PDF real del DS-010-2015-SA.
