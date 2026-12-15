"""Protect Pages retries from ambiguous same-named artifacts."""
import re
from pathlib import Path
import unittest

WORKFLOW = Path(__file__).resolve().parents[1] / ".github/workflows/pages.yml"


def action_input(action, name, default):
    lines = WORKFLOW.read_text(encoding="utf-8").splitlines()
    start = next(i for i, line in enumerate(lines) if f"uses: actions/{action}@" in line)
    for line in lines[start+1:]:
        if line.startswith("      - "):
            break
        if match := re.fullmatch(rf"          {name}: (.+)", line):
            return match[1]
    return default


def attempt_name(template, attempt):
    return template.replace("${{ github.run_attempt }}", str(attempt))


class PagesWorkflowTests(unittest.TestCase):
    def test_deploy_selects_one_upload_even_after_a_retry(self):
        uploader = action_input("upload-pages-artifact", "name", "github-pages")
        deployer = action_input("deploy-pages", "artifact_name", "github-pages")
        retained_uploads = [attempt_name(uploader, attempt) for attempt in (1, 2)]
        for attempt in (1, 2):
            with self.subTest(attempt=attempt):
                selected = attempt_name(deployer, attempt)
                self.assertEqual(selected, retained_uploads[attempt - 1])
                self.assertEqual(retained_uploads.count(selected), 1, retained_uploads)


if __name__ == "__main__":
    unittest.main()
