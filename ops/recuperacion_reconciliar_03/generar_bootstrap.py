"""Genera bootstrap.py desde bootstrap_plantilla.py embebiendo el adapter v2 exacto (6651769a...)."""
import hashlib
from pathlib import Path

AQUI = Path(__file__).resolve().parent
ADAPTER_V2_SHA = '6651769ade73a3c4c9aefd23dcc0ceddc96f90a299da52d6158b307e6e4d3f7a'
MARCA = "ADAPTER = None  # lo reemplaza generar_bootstrap.py por el codigo exacto del adapter v2"


def generar():
    adapter = (AQUI.parent / 'cierre_gold_bloque4' / 'adapter.py').read_text(encoding='utf-8')
    assert hashlib.sha256(adapter.encode()).hexdigest() == ADAPTER_V2_SHA
    plantilla = (AQUI / 'bootstrap_plantilla.py').read_text(encoding='utf-8')
    assert plantilla.count(MARCA) == 1 and '\r' not in plantilla
    return plantilla.replace(MARCA, 'ADAPTER = ' + repr(adapter))


if __name__ == '__main__':
    t = generar()
    (AQUI / 'bootstrap.py').write_bytes(t.encode('utf-8'))
    print('bootstrap_sha256', hashlib.sha256(t.encode('utf-8')).hexdigest())
