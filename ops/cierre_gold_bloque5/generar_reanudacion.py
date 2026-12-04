"""Genera reanudar_fase8_002_persistir.py a partir del script del Bloque 4 (commit 85b51f7).

    python ops/cierre_gold_bloque5/generar_reanudacion.py

Cambios, todos verificados como reemplazos unicos:
1. main() del Bloque 4 se sustituye por fragmento_reanudacion.py: reanuda desde persistir y reutiliza
   exclusion, bigquery, transferir, registro, etiquetas y reconciliar (Recovery 03) fijados por generacion y SHA-256.
2. Los helpers, constantes, adapter v2, BOOT_ORIGINAL, finish_ml() (ML) y retirar_recovery02() quedan verbatim.
3. La simulacion (BVL_F8_SIMULAR=1) avanza hasta el primer envio a Cloud Run: firma y creaciones GCS se
   sustituyen por vistas previas locales; IAM, KMS, ejecuciones y escrituras siguen bloqueadas.
"""
import hashlib
import importlib.util
from pathlib import Path

AQUI = Path(__file__).resolve().parent
B4 = AQUI.parent / 'cierre_gold_bloque4'
B4_SHA = '7a0f021b5f8f3cbf4b6d88375474b8911777187156ddcc5bb97701b2f0cd03bc'
SALIDA = AQUI / 'reanudar_fase8_002_persistir.py'

DOC_B4 = '"""Cierre supervisado F8 desde staging Gold 002 verificado; no reconstruye ni repite Gold o Silver."""'
DOC_B5 = '''"""Reanudacion supervisada F8 (Bloque 5) desde persistir, sobre el checkpoint Gold 002 verificado.

Uso (Lizeth, cuenta Quality, mismos archivos locales del Bloque 4):
    BVL_F8_SIMULAR=1 BVL_F8_RENOVAR_HASTA=<UTC> python3 reanudar_fase8_002_persistir.py   # simulacion, sin cambios
    BVL_F8_RENOVAR_HASTA=<UTC> python3 reanudar_fase8_002_persistir.py                    # ejecucion supervisada
    BVL_F8_DETENER_EN=persistir|liberar  detiene limpiamente tras esa etapa y retira los permisos renovados.

Reutiliza exclusion, bigquery, transferir, registro, etiquetas y reconciliar sin repetirlos. Cuatro autorizaciones
independientes con firma KMS de Quality: persistir, liberar reserva, procesar ML y publicar ML.
"""'''

SIM_CREATE = "    def create(cl,u,raw,ctype='application/json'):raise SimulacionTerminada('crear '+u)\n"
SIM_CREATE_B5 = (
    "    def create(cl,u,raw,ctype='application/json'):\n"
    "        save('creado_'+u.rsplit('/',1)[-1],raw);log('[SIMULACION] crearia',u,'sha256',sha(raw))\n"
    "        return {'uri':u,'generation':'0','sha256':sha(raw),'size_bytes':len(raw)}\n"
    "    def signed(cl,prefix,name,doc,key):\n"
    "        raw=enc(doc);save(name+'.json',raw);log('[SIMULACION] firmaria con KMS Quality',prefix+name+'.json','sha256',sha(raw))\n"
    "        return ({'uri':prefix+name+'.json','generation':'0','sha256':sha(raw),'size_bytes':len(raw)},\n"
    "                {'uri':prefix+name+'.sig','generation':'0','sha256':'SIMULACION','size_bytes':0})\n")


def sha(b):
    return hashlib.sha256(b).hexdigest()


def gen_b4():
    spec = importlib.util.spec_from_file_location('gen_b4', B4 / 'generar_cierre_bloque4.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def generar() -> str:
    t = (B4 / 'cerrar_fase8_002_bloque4.py').read_text(encoding='utf-8')
    assert sha(t.encode()) == B4_SHA, 'Script del Bloque 4 distinto del commit 85b51f7'
    assert t.count('\ndef main():\n') == 1 and t.count('\ndef fingerprint(uri):\n') == 1
    head, resto = t.split('\ndef main():\n')
    main_b4, tail = resto.split('\ndef fingerprint(uri):\n')
    ini = main_b4.index("        rboot='''") + len("        rboot=")
    fin = main_b4.index("'''\n", ini + 3) + 3
    rboot = main_b4[ini:fin]
    g = gen_b4()
    frag = (AQUI / 'fragmento_reanudacion.py').read_text(encoding='utf-8')
    for marca, valor in (('BOOT_A_B_INSERTADOS', g.BOOT_A + '\n    ' + g.BOOT_B), ('RBOOT_INSERTADO', rboot)):
        assert frag.count(marca) == 1, marca
        frag = frag.replace(marca, valor)
    assert head.count(DOC_B4) == 1 and tail.count(SIM_CREATE) == 1
    head = head.replace(DOC_B4, DOC_B5)
    tail = tail.replace(SIM_CREATE, SIM_CREATE_B5)
    return head + '\n' + frag + '\ndef fingerprint(uri):\n' + tail


if __name__ == '__main__':
    s = generar()
    compile(s, SALIDA.name, 'exec')
    SALIDA.write_text(s, encoding='utf-8', newline='\n')
    print(SALIDA.name, sha(s.encode()))
