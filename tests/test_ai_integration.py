import unittest
import sys
import os
from collections import deque

# Añadir el path del proyecto al sys.path
sys.path.append(os.getcwd())

from services.ai.context import get_user_context, register_ai_event
from services.ai.router import analyze_intent
from core.processor import ai_meta

class TestAIIntegration(unittest.TestCase):
    def setUp(self):
        self.user_id = "123456789"
        self.test_data = {"type": "test_event", "value": 100}

    def test_context_manager(self):
        """Verifica que el Context Manager guarde eventos correctamente."""
        ctx = get_user_context(self.user_id)
        # Limpiar eventos previos
        ctx.events.clear()
        
        register_ai_event(self.user_id, self.test_data)
        
        self.assertEqual(len(ctx.events), 1)
        self.assertEqual(ctx.events[0]["type"], "test_event")
        self.assertIn("_timestamp", ctx.events[0])

    def test_processor_interceptor(self):
        """Verifica que ai_meta registre el evento automáticamente."""
        ctx = get_user_context(self.user_id)
        ctx.events.clear()
        
        # Al llamar a ai_meta con user_id, debería registrarse el evento
        ai_meta(self.test_data, user_id=self.user_id)
        
        self.assertEqual(len(ctx.events), 1)

    def test_router_logic(self):
        """Verifica que el router distinga entre RAM e IA."""
        # Consultas de RAM (Deben retornar is_complex=False)
        _, complex1 = analyze_intent("spread")
        _, complex2 = analyze_intent("Dame el precio")
        
        # Consultas de IA (Deben retornar is_complex=True)
        _, complex3 = analyze_intent("¿Es buen momento para comprar?")
        _, complex4 = analyze_intent("Si mi costo es 0.5% analiza mi rentabilidad")
        
        self.assertFalse(complex1)
        self.assertFalse(complex2)
        self.assertTrue(complex3)
        self.assertTrue(complex4)

    def test_allowance_reset(self):
        """Verifica el cupo bancario de $5000."""
        ctx = get_user_context(self.user_id)
        ctx.allowance_usd = 5000.0
        
        success = ctx.consume_allowance(1000.0)
        self.assertTrue(success)
        self.assertEqual(ctx.allowance_usd, 4000.0)
        
        # Intento de gasto excesivo
        fail = ctx.consume_allowance(10000.0)
        self.assertFalse(fail)

if __name__ == "__main__":
    unittest.main()
