"""Pruebas F8 acotadas al arranque sin SparkContext. Nunca contactan GCP."""
import ast
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'processing'))
import f8_quality_verifier as verifier


class PreSparkTrust(unittest.TestCase):
    def _ratified(self):
        return {
            'operationally_ratified': True,
            'execution_authorized': True,
            'public_key_pem_sha256': verifier.KMS_PEM_SHA256,
            'algorithm': 'EC_SIGN_P256_SHA256',
            'signature_encoding': 'DER',
            'signed_content': 'EXACT_JSON_BYTES',
            'project': 'bvl-analytics-2026',
            'region': 'southamerica-west1',
        }

    def _write(self, base, data):
        path = Path(base) / verifier.TRUST_FILENAME
        path.write_text(json.dumps(data, sort_keys=True), encoding='utf-8')
        return path

    def test_trust_no_ratificado_rechazado(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._write(tmp, {**self._ratified(), 'execution_authorized': False})
            with patch.object(verifier, '__file__', str(Path(tmp)/'otro/modulo.py')):
                with patch('os.getcwd', return_value=tmp):
                    with self.assertRaisesRegex(verifier.QualityF8Error, 'NO_RATIFICADO'):
                        verifier.load_quality_trust_pre_spark()

    def test_trust_ratificado_temporal_sin_spark_context(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._write(tmp, self._ratified())
            with patch.object(verifier, '__file__', str(Path(tmp)/'otro/modulo.py')):
                with patch('os.getcwd', return_value=tmp):
                    got = verifier.load_quality_trust_pre_spark()
            self.assertTrue(got['operationally_ratified'])

    def test_trust_ausente_bloquea(self):
        with tempfile.TemporaryDirectory() as tmp:
            with patch.object(verifier, '__file__', str(Path(tmp)/'otro/modulo.py')):
                with patch('os.getcwd', return_value=tmp):
                    with self.assertRaisesRegex(verifier.QualityF8Error, 'TRUST_NO_ACREDITADO'):
                        verifier.load_quality_trust_pre_spark()

    def test_trust_divergente_bloquea(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)/'work'
            mod = Path(tmp)/'mod'
            work.mkdir(); mod.mkdir()
            self._write(work, self._ratified())
            self._write(mod, {**self._ratified(), 'status':'ADULTERADO'})
            with patch.object(verifier, '__file__', str(mod/'f8_quality_verifier.py')):
                with patch('os.getcwd', return_value=str(work)):
                    with self.assertRaisesRegex(verifier.QualityF8Error, 'DIVERGENTES'):
                        verifier.load_quality_trust_pre_spark()

    def test_trust_enlace_simbolico_bloquea(self):
        with tempfile.TemporaryDirectory() as tmp:
            data=Path(tmp)/'real.json'
            data.write_text(json.dumps(self._ratified()), encoding='utf-8')
            (Path(tmp)/verifier.TRUST_FILENAME).symlink_to(data)
            with patch.object(verifier, '__file__', str(Path(tmp)/'otro/modulo.py')):
                with patch('os.getcwd', return_value=tmp):
                    with self.assertRaisesRegex(verifier.QualityF8Error, 'RUTA_NO_REGULAR'):
                        verifier.load_quality_trust_pre_spark()

    def test_sin_sparkfiles_en_verificador(self):
        src = (ROOT/'scripts/processing/f8_quality_verifier.py').read_text()
        self.assertNotIn('SparkFiles.get(', src)
        self.assertNotIn('from pyspark import SparkFiles', src)

    def test_trust_antes_de_spark_en_entrypoint(self):
        tree=ast.parse((ROOT/'scripts/processing/cotizaciones_incremental_desde_bronze.py').read_text())
        main=next(node for node in tree.body if isinstance(node,ast.FunctionDef) and node.name=='main')
        locations = {}
        for node in ast.walk(main):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Name) and node.func.id in (
                    'load_quality_trust_pre_spark','preflight_cloud_dependencies'):
                locations[node.func.id]=node.lineno
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute) and node.func.attr=='getOrCreate':
                locations['spark_get_or_create']=node.lineno
        self.assertLess(locations['load_quality_trust_pre_spark'], locations['spark_get_or_create'])
        self.assertLess(locations['preflight_cloud_dependencies'],locations['spark_get_or_create'])


if __name__ == '__main__':
    unittest.main()
