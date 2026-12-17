import re
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
BOT = (RAIZ / "supabase/functions/telegram-bot/index.ts").read_text(encoding="utf-8")
WIKI = (RAIZ / "docs/COMANDOS.md").read_text(encoding="utf-8")


class ComandosWikiTest(unittest.TestCase):
    def test_todo_comando_del_menu_esta_en_la_wiki_y_en_el_bot(self):
        menu = re.findall(r'\{ command: "([a-z]+)", description', BOT)
        self.assertGreater(len(menu), 30)
        bloque = BOT[BOT.index("const COMANDOS_WIKI"): BOT.index("const COMANDOS_USUARIO")]
        for c in set(menu) - {"start"}:
            self.assertIn(f"`/{c}", WIKI, f"/{c} no está en docs/COMANDOS.md")
            self.assertIn(f'"/{c}', bloque, f"/{c} no está en COMANDOS_WIKI del bot")


if __name__ == "__main__":
    unittest.main()
