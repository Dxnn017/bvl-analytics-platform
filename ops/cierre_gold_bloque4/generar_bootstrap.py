"""Genera bootstrap.py = bootstrap productivo cierre_productivo_002 con el adapter v2 embebido.

    python ops/cierre_gold_bloque4/generar_bootstrap.py

Unico cambio: la linea `ADAPTER = ...`. Verifica que la base sea la entregada por Lizeth
(sha256 de bootstrap y adapter) y que el resto del archivo quede identico. Imprime los hashes que
deben ir en cada entrada de etapa firmada (bootstrap_sha256, adapter_source_sha256).
"""
import hashlib
from pathlib import Path

AQUI = Path(__file__).resolve().parent
BASE = AQUI / 'base_cierre_productivo_002'
BASE_BOOTSTRAP_SHA = 'ad1274de72707e4bca7b93525f90ef99cfb182b6b4669be6f5e92d2fd9a7f760'
BASE_ADAPTER_SHA = 'd19e9bebffd6db10c1ac9c7b1f5a632794dfcc999c6ccf564fc188aae636987e'


def sha(b):
    return hashlib.sha256(b).hexdigest()


def generar():
    base_b = (BASE / 'bootstrap.py').read_bytes()
    base_a = (BASE / 'adapter.py').read_bytes()
    assert sha(base_b) == BASE_BOOTSTRAP_SHA and sha(base_a) == BASE_ADAPTER_SHA, 'Base distinta de la entregada'
    adapter = (AQUI / 'adapter.py').read_text(encoding='utf-8')
    assert '\r' not in adapter
    lineas = base_b.decode('utf-8').split('\n')
    idx = [i for i, l in enumerate(lineas) if l.startswith('ADAPTER = ')]
    assert len(idx) == 1
    ns = {}
    exec(lineas[idx[0]], ns)
    assert ns['ADAPTER'] == base_a.decode('utf-8'), 'Adapter embebido distinto de adapter.py base'
    nuevas = list(lineas)
    nuevas[idx[0]] = 'ADAPTER = ' + repr(adapter)
    texto = '\n'.join(nuevas)
    ns = {}
    exec(nuevas[idx[0]], ns)
    assert ns['ADAPTER'] == adapter
    assert [l for i, l in enumerate(nuevas) if i != idx[0]] == [l for i, l in enumerate(lineas) if i != idx[0]]
    return texto, adapter


def main():
    texto, adapter = generar()
    (AQUI / 'bootstrap.py').write_bytes(texto.encode('utf-8'))
    print('bootstrap_sha256      ', sha(texto.encode('utf-8')))
    print('adapter_source_sha256 ', sha(adapter.encode('utf-8')))


if __name__ == '__main__':
    main()
