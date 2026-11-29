"""Pruebas acotadas del nuevo ejecutor; no realizan llamadas GCP."""
import copy
import json
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
import final_5549 as f


class FinalGates(unittest.TestCase):
    def test_presupuesto(self):
        self.assertEqual(f.STMT_CAP,64*1024**2)
        self.assertLessEqual(f.HIST_BILL+f.SCRIPT_CAP,f.MAX_ATTEMPT)
    def test_sql_archivo(self):
        sql=(Path.cwd()/f.SQL_PATH).read_bytes()
        self.assertEqual(f.sha(sql),f.SQL_SHA)
        s=sql.decode(); self.assertEqual(s.count('INSERT INTO '),10); self.assertEqual(s.count(';'),52)
        self.assertEqual(s.count('COMMIT TRANSACTION;'),1)
        self.assertNotIn('REPLAY_NOOP',s)
        self.assertNotIn('ASSERT FALSE',s)
    def test_clave_no_acreditada(self):
        with self.assertRaises(ValueError): f.signed(b'{}',b'fake',b'wrong')
    def test_intencion_previa_no_reenvia_404(self):
        with tempfile.TemporaryDirectory() as d:
            e=SimpleNamespace(journal=Path(d),jid='test_job',scope={'test':1},config=lambda _: {'query':'candidate'})
            g=SimpleNamespace(hash='test_hash'); cloud=Mock();cloud.get_job.return_value=None
            (e.journal/'final_5549.intent.json').write_text('{}')
            with self.assertRaisesRegex(ValueError,'no reenviar'): f.execute(e,g,cloud)
            cloud.preflight.assert_not_called();cloud.request.assert_not_called()
    def test_job_existente_no_reenvia(self):
        with tempfile.TemporaryDirectory() as d:
            e=SimpleNamespace(journal=Path(d),jid='test_job',scope={'test':1},config=lambda _: {'query':'candidate'})
            g=SimpleNamespace(hash='test_hash'); cloud=Mock();cloud.get_job.return_value={'status':{'state':'DONE'}}
            intent={'job_id':e.jid,'authorization_sha256':g.hash,'scope_sha256':f.digest(e.scope),'configuration':{'query':e.config(g.hash)}}
            f.exclusive(e.journal/'final_5549.intent.json',intent)
            f.execute(e,g,cloud);cloud.preflight.assert_not_called();cloud.request.assert_not_called()
    def test_intencion_antes_de_post_unico(self):
        with tempfile.TemporaryDirectory() as d:
            e=SimpleNamespace(journal=Path(d),jid='test_job',scope={'test':1},config=lambda _: {'query':'candidate'})
            g=SimpleNamespace(hash='test_hash',end=f.now()+timedelta(minutes=30),check=Mock());cloud=Mock();cloud.get_job.return_value=None;cloud.preflight.return_value={}
            def submit(*args,**kwargs):
                self.assertTrue((e.journal/'final_5549.intent.json').is_file()); raise RuntimeError('respuesta incierta')
            cloud.request.side_effect=submit
            with self.assertRaisesRegex(RuntimeError,'incierta'): f.execute(e,g,cloud)
            self.assertEqual(cloud.request.call_count,1)
            with self.assertRaisesRegex(ValueError,'no reenviar'): f.execute(e,g,cloud)
            self.assertEqual(cloud.request.call_count,1)
    def test_liberacion_no_usa_firma_final(self):
        with self.assertRaisesRegex(ValueError,'autorizacion de liberacion firmada'):
            f.release(None,None,SimpleNamespace(resultado=Path('report.json'),liberacion=Path('release.json'),firma_liberacion=None))

if __name__=='__main__': unittest.main()
