import unittest

from scripts.check_consumer_fixtures import FIXTURES


class ConsumerFixtureConfigurationTests(unittest.TestCase):
    def test_only_repository_owned_consumer_fixtures_are_selected(self):
        self.assertEqual(
            FIXTURES,
            (
                "tests/fixtures/documentation_consumer/Cargo.toml",
                "tests/fixtures/discovery_consumer/Cargo.toml",
                "tests/fixtures/discovery_provider/Cargo.toml",
            ),
        )
        self.assertTrue(all(path.startswith("tests/fixtures/") for path in FIXTURES))


if __name__ == "__main__":
    unittest.main()
