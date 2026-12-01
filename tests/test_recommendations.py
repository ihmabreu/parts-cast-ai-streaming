import unittest

from dashboard.recommendations import parse_recommendation


class ParseRecommendationTests(unittest.TestCase):
    def test_bare_json(self):
        parsed = parse_recommendation('{"decision": "REORDER", "recommended_quantity": 10, "rationale": "Low stock"}')
        self.assertEqual(parsed, {"decision": "REORDER", "recommended_quantity": 10, "rationale": "Low stock"})

    def test_json_inside_markdown(self):
        response = 'Summary\n\n```json\n{"decision": "MONITOR", "recommended_quantity": 0, "rationale": "OK"}\n```\nNote.'
        self.assertEqual(parse_recommendation(response)["decision"], "MONITOR")

    def test_unparseable_or_empty_response(self):
        for response in (None, "", "no json here", "[1, 2]"):
            self.assertEqual(parse_recommendation(response)["decision"], None, response)


if __name__ == "__main__":
    unittest.main()
