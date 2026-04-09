import re

class AIPostprocessor:
    @staticmethod
    def clean(response_text: str) -> str:
        """
        Formatea el documento arrojado por Gemini para adaptarlo 
        al ParseMode nativo HTML o MarkdownV2 ligero de Telegram, 
        purgando estructuras rotas.
        """
        text = response_text.strip()
        
        # Eliminar asteriscos dobles sueltos o transformarlos si usamos HTML (Telegram prefiere <b>)
        # Opcional: Gemini lanza markdown (**negritas**). Lo mapeamos a HTML para Telegram:
        text = re.sub(r'\*\*(.+?)\*\*', r'<b>\1</b>', text)
        
        # Bloques de código (evitar problemas si hay comillas crudas)
        
        return text
