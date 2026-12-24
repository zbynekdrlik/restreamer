"""#476: CI takes the e2e key from YouTube by its title and refuses one with a fixed resolution."""

import importlib.util
import pathlib
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "ci" / "e2e_youtube_key.py"
spec = importlib.util.spec_from_file_location("e2e_youtube_key", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def stream(title="e2e rtmp", resolution="variable", frame_rate="variable", kind="rtmp", key="k-1"):
    return {
        "snippet": {"title": title},
        "cdn": {
            "ingestionType": kind,
            "resolution": resolution,
            "frameRate": frame_rate,
            "ingestionInfo": {"streamName": key},
        },
    }


class PickKey(unittest.TestCase):
    def test_takes_the_variable_key_of_that_title(self):
        items = [stream("e2e rtmp 2160p (old, #476)", "2160p", "30fps", key="old"), stream(key="new"), stream("other", key="x")]
        self.assertEqual(mod.pick_key(items, "e2e rtmp"), "new")

    def test_refuses_a_fixed_resolution(self):
        with self.assertRaisesRegex(ValueError, "2160p"):
            mod.pick_key([stream(resolution="2160p", frame_rate="30fps")], "e2e rtmp")

    def test_refuses_a_fixed_frame_rate(self):
        with self.assertRaisesRegex(ValueError, "30fps"):
            mod.pick_key([stream(frame_rate="30fps")], "e2e rtmp")

    def test_refuses_none_and_two(self):
        with self.assertRaisesRegex(ValueError, "found 0"):
            mod.pick_key([stream("other")], "e2e rtmp")
        with self.assertRaisesRegex(ValueError, "found 2"):
            mod.pick_key([stream(key="a"), stream(key="b")], "e2e rtmp")

    def test_an_error_never_names_the_key(self):
        with self.assertRaises(ValueError) as caught:
            mod.pick_key([stream(resolution="2160p", key="secret-key")], "e2e rtmp")
        self.assertNotIn("secret-key", str(caught.exception))


class Workflow(unittest.TestCase):
    def test_ci_uses_the_script_and_not_the_old_secret(self):
        ci = (SCRIPT.parents[2] / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
        self.assertIn("scripts/ci/e2e_youtube_key.py", ci)
        self.assertNotIn("secrets.YOUTUBE_STREAM_KEY", ci)


if __name__ == "__main__":
    unittest.main()
