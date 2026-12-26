import unittest

from app.logic import merge_desc, normalize_summary_block_layout


class MergeDescriptionTests(unittest.TestCase):
    def test_long_personal_description_is_never_truncated(self):
        existing="Mon récit personnel. "*120
        with self.assertRaises(ValueError):
            merge_desc(existing,"🔥 Énergie estimée : 860 kcal")

    def test_keeps_footer_lines_visually_separated(self):
        block = normalize_summary_block_layout(
            "⛰️ VAM max : 700 m/h\n"
            "⛰️ Montée la plus longue : 1,4 km\n"
            "\nVoir l'analyse complète : https://example.com/activity/1\n"
            "\nPour tous les fans de data —> Join us : https://example.com/"
        )

        self.assertIn(
            "⛰️ Montée la plus longue : 1,4 km\n\n"
            "Voir l'analyse complète : https://example.com/activity/1\n\n"
            "Pour tous les fans de data —> Join us : https://example.com/",
            block,
        )

    def test_keeps_existing_user_description_first(self):
        result = merge_desc("Mon commentaire\n\nBloc d'un autre service", "⛰️ VAM : 700 m/h")

        self.assertEqual(
            result,
            "Mon commentaire\n\nBloc d'un autre service\n\n⛰️ VAM : 700 m/h",
        )

    def test_replaces_own_block_and_preserves_content_after_it(self):
        existing = (
            "Mon commentaire\n\n"
            "━━ RUNNING DATA REPORT ━━\n"
            "⛰️ VAM : 600 m/h\n"
            "━━ FIN DATA REPORT ━━\n\n"
            "Bloc d'un autre service"
        )
        result = merge_desc(existing, "⛰️ VAM : 700 m/h")

        self.assertEqual(
            result,
            "Mon commentaire\n\nBloc d'un autre service\n\n⛰️ VAM : 700 m/h",
        )

    def test_incomplete_markers_and_overflow_are_rejected(self):
        for marker in ("━━ DATA REPORT ━━", "━━ RUNNING DATA REPORT ━━"):
            with self.subTest(marker=marker), self.assertRaises(ValueError):
                merge_desc("Mon texte\n" + marker, "nouveau")
        with self.assertRaises(ValueError):
            merge_desc("x" * 1795, "rapport")

    def test_legacy_and_current_reports_are_replaced_without_duplicates(self):
        current = "━━ DATA REPORT ━━\nRapport actualisé\n━━ FIN DATA REPORT ━━"
        for marker in ("━━ DATA REPORT ━━", "━━ RUNNING DATA REPORT ━━"):
            with self.subTest(marker=marker):
                existing = (f"Mon texte\n\n{marker}\n"
                            "80 % entre 70–180 mg/dL (courbe reconstituée)\n"
                            "Valeurs intermédiaires estimées entre les mesures du capteur.\n"
                            "━━ FIN DATA REPORT ━━\n\nAutre service")
                result = merge_desc(existing, current)
                self.assertEqual(result, "Mon texte\n\nAutre service\n\n" + current)
                self.assertEqual(merge_desc(result, current), result)
                self.assertNotIn("RUNNING DATA REPORT", result)
                self.assertNotIn("courbe reconstituée", result)
                self.assertNotIn("Valeurs intermédiaires estimées", result)

    def test_mixed_legacy_and_current_reports_are_ambiguous(self):
        existing = ("━━ RUNNING DATA REPORT ━━\nAncien\n━━ FIN DATA REPORT ━━\n"
                    "━━ DATA REPORT ━━\nNouveau\n━━ FIN DATA REPORT ━━")
        with self.assertRaises(ValueError):
            merge_desc(existing, "nouveau")

    def test_unmarked_legacy_text_is_not_guessed(self):
        text = "Mon texte\n⛰️ VAM : 600 m/h\nPour tous les fans de data —> Join us : https://example.com/"
        self.assertEqual(merge_desc(text, "nouveau"), text + "\n\nnouveau")

if __name__ == "__main__":
    unittest.main()
