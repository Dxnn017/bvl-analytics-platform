import sys, unittest, tempfile
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[3]/'src/gold/bigquery/historico'))
import puente_transferencia_reserva as m
class Tests(unittest.TestCase):
    def test_bytes(self):
        b=b'abc'; r={'size_bytes':3,'sha256':m.sha(b),'generation':'1'}
        self.assertEqual(m.verificar_bytes(r,b,'1'),b)
    def test_generation(self):
        with self.assertRaises(ValueError): m.verificar_bytes({'size_bytes':3,'sha256':m.sha(b'abc'),'generation':'1'},b'abc','2')
    def test_hash(self):
        with self.assertRaises(ValueError): m.verificar_bytes({'size_bytes':3,'sha256':m.sha(b'abc'),'generation':'1'},b'xyz','1')
    def test_lock(self):
        a=m.AlmacenSimulado(); t=m.adquirir_simulado(a,'b','r','v')
        m.liberar_simulado(a,t,jobs_activos=False,estado_confirmado=True)
        self.assertNotIn(m.LOCK,a.objetos)
    def test_concurrent(self):
        a=m.AlmacenSimulado(); m.adquirir_simulado(a,'b','r','v')
        with self.assertRaises(m.ConflictoReserva): m.adquirir_simulado(a,'c','r','v')
    def test_stale_token(self):
        a=m.AlmacenSimulado(); t=m.adquirir_simulado(a,'b','r','v'); m.liberar_simulado(a,t,jobs_activos=False,estado_confirmado=True); m.adquirir_simulado(a,'c','r','v')
        with self.assertRaises(ValueError): m.liberar_simulado(a,t,jobs_activos=False,estado_confirmado=True)
    def test_active(self):
        a=m.AlmacenSimulado(); t=m.adquirir_simulado(a,'b','r','v')
        with self.assertRaises(ValueError): m.liberar_simulado(a,t,jobs_activos=True,estado_confirmado=True)
    def test_unconfirmed(self):
        a=m.AlmacenSimulado(); t=m.adquirir_simulado(a,'b','r','v')
        with self.assertRaises(ValueError): m.liberar_simulado(a,t,jobs_activos=False,estado_confirmado=False)
    def test_block(self):
        with self.assertRaises(PermissionError): m.exigir_autorizacion_operativa()
    def test_nonlocal(self):
        with self.assertRaises(ValueError): m.adquirir_simulado(object(),'b','r','v')
    def test_transfer(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d); inv={}
            for p in m.PRODUCTOS:
                r=root/p/'part.parquet'; r.parent.mkdir(); r.write_bytes(b'fixture'); inv[p]=[{'relative_path':p+'/part.parquet','size_bytes':7,'sha256':m.sha(b'fixture')}]
            self.assertEqual(len(m.plan_transferencia(root,'batch_1',inv)),3)
            r.write_bytes(b'altered')
            with self.assertRaises(ValueError): m.plan_transferencia(root,'batch_1',inv)
if __name__=='__main__': unittest.main(verbosity=2)
