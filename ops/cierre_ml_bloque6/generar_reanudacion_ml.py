"""Genera reanudar_fase8_002_ml.py a partir del script del Bloque 5 (commit 4461a37).

    python ops/cierre_ml_bloque6/generar_reanudacion_ml.py

Reemplazos exactos y unicos:
1. main() del Bloque 5 -> fragmento_ml.py: verifica Gold cerrado (persistir y liberar COMPLETAS), retira los permisos
   temporales de la sesion fallida y ejecuta solo finish_ml() con intentos nuevos.
2. verificar_checkpoint(): el control "ML ya iniciado" admite unicamente el intento fallido acreditado (ml_previo_ok).
3. verificar_checkpoint(): lista las ejecuciones del workflow con view=FULL (la vista basica omite `argument`,
   necesario para reconocer persistir COMPLETA; defecto del Bloque 5 detectado en la simulacion real).
4. finish_ml(): el batch usa ML_IMAGE (runtime con numpy/pandas) y la solicitud firmada por Quality cita esa imagen.
Todo lo demas (verificaciones Gold, IAM, KMS, ML, simulacion) queda verbatim.
"""
import hashlib
from pathlib import Path

AQUI = Path(__file__).resolve().parent
B5 = AQUI.parent / 'cierre_gold_bloque5' / 'reanudar_fase8_002_persistir.py'
B5_SHA = '14ead4ceb01641e30cc37d596d8774c193426849aa6351a1e260cc28742f2a10'
SALIDA = AQUI / 'reanudar_fase8_002_ml.py'

def _doc_b5():
    import importlib.util
    spec = importlib.util.spec_from_file_location('gen_b5', AQUI.parent / 'cierre_gold_bloque5' / 'generar_reanudacion.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m.DOC_B5


DOC_B6 = '''"""Reanudacion supervisada F8 (Bloque 6): SOLO ML, con la imagen runtime corregida (numpy/pandas).

Uso (Lizeth, cuenta Quality, mismos archivos locales del Bloque 5):
    BVL_F8_SIMULAR=1 BVL_F8_RENOVAR_HASTA=<UTC> python3 reanudar_fase8_002_ml.py   # simulacion, sin cambios
    BVL_F8_RENOVAR_HASTA=<UTC> python3 reanudar_fase8_002_ml.py                    # ejecucion supervisada
    BVL_F8_SESION_B5=<carpeta>  solo si hay mas de una sesion en reanudacion_bloque5/.

Gold, BigQuery, persistir y liberar se verifican completos y NO se repiten. Retira los permisos temporales de la
sesion fallida y ejecuta procesar y publicar ML en intentos nuevos, cada uno con su firma KMS de Quality.
"""'''
ML_CHECK = ("    for pre in (C+'audit/ml/run_id='+RUN5+'/',C+'authorizations/ml/run_id='+RUN5+'/',C+'requests/recurrent/ml/run_id='+RUN5+'/')"
            ":need(not glist(pre),'ML ya iniciado: '+pre)\n")
ML_CHECK_B6 = "    ml_previo_ok()\n"
WFX = "wx=api('GET',WH+'/'+WROOT+'bvl-gold-t22-cierre-002/executions').get('executions',[])"
WFX_B6 = "wx=api('GET',WH+'/'+WROOT+'bvl-gold-t22-cierre-002/executions',params={'view':'FULL'}).get('executions',[])"
IMG = "'containerImage':DP_IMAGE,'properties':props"
IMG_B6 = "'containerImage':ML_IMAGE,'properties':props"
NOTA = "'nota':'Cierre supervisado F8; solicitud fijada por Quality'}"
NOTA_B6 = "'nota':'Cierre supervisado F8; solicitud fijada por Quality','imagen_runtime_ml':ML_IMAGE}"


def sha(b):
    return hashlib.sha256(b).hexdigest()


def generar() -> str:
    t = B5.read_text(encoding='utf-8')
    assert sha(t.encode()) == B5_SHA, 'Script del Bloque 5 distinto del commit 4461a37'
    assert t.count('\ndef main():\n') == 1 and t.count('\ndef fingerprint(uri):\n') == 1
    head, resto = t.split('\ndef main():\n')
    _, tail = resto.split('\ndef fingerprint(uri):\n')
    for viejo, nuevo in ((_doc_b5(), DOC_B6), (ML_CHECK, ML_CHECK_B6), (WFX, WFX_B6)):
        assert head.count(viejo) == 1, viejo[:60]
        head = head.replace(viejo, nuevo)
    for viejo, nuevo in ((IMG, IMG_B6), (NOTA, NOTA_B6)):
        assert tail.count(viejo) == 1, viejo[:60]
        tail = tail.replace(viejo, nuevo)
    frag = (AQUI / 'fragmento_ml.py').read_text(encoding='utf-8')
    return head + '\n' + frag + '\ndef fingerprint(uri):\n' + tail


if __name__ == '__main__':
    s = generar()
    compile(s, SALIDA.name, 'exec')
    SALIDA.write_text(s, encoding='utf-8', newline='\n')
    print(SALIDA.name, sha(s.encode()))
