"""Pin the release workflows: publish only a merged release PR, and push only its tag."""

from pathlib import Path
import re
import unittest

import release_pr
import release_project as project

ROOT = Path(__file__).resolve().parents[2]


def read(name):
    return (ROOT / f".github/workflows/{name}.yml").read_text()


class WorkflowTests(unittest.TestCase):
    def test_merged_pr_is_verified_before_credentials_are_used(self):
        workflow = read("release")
        handoff, release = workflow.split("\n  release:\n", 1)
        self.assertIn(f"  push:\n    branches: [{project.BRANCH}]\n    paths: [version.sbt]\n", workflow)
        self.assertNotIn("pull_request_target", workflow)
        self.assertIn("release_pr.py handoff", handoff)
        for text in ("environment:", "secrets.", ": write"):
            self.assertNotIn(text, handoff)
        self.assertIn("    needs: handoff\n    if: needs.handoff.outputs.release == 'true'\n", release)
        self.assertIn("    environment: release\n", release)
        self.assertLess(release.index("release_pr.py publish-input"), release.index("secrets."))
        self.assertLess(release.index("name: Prepare release"), release.index("verify-release"))
        self.assertLess(release.index("verify-release"), release.index("verify-tags"))
        self.assertLess(release.index("verify-tags"), release.index("name: Perform release"))
        self.assertLess(release.index("name: Perform release"), release.index("name: Push signed release tag"))

    def test_only_the_release_tag_is_pushed(self):
        for name in ("release", "release-dry-run", "release-pr"):
            workflow = read(name)
            pushes = re.findall(r"git push.*", workflow)
            self.assertEqual(pushes, ['git push origin "refs/tags/v$VERSION"'] if name == "release" else [])
            self.assertEqual(workflow.count("uses: actions/checkout@"),
                             workflow.count("persist-credentials: false"))
            for action in re.findall(r"uses: (\S+)", workflow):
                self.assertRegex(action, r"@[0-9a-f]{40}$")

    def test_dry_run_cannot_push_or_publish(self):
        workflow = read("release-dry-run")
        self.assertIn("permissions:\n  contents: read\n", workflow)
        self.assertNotIn(": write", workflow)
        self.assertNotRegex(workflow, r"(?m)(?:make|\") release$")
        self.assertRegex(workflow, r"(?m)(?:make|\") release-dry-run$")

    def test_release_pr_uses_the_release_jdk_without_credentials(self):
        workflow = read("release-pr")
        for text in ("secrets.", ": write", "environment:"):
            self.assertNotIn(text, workflow)
        self.assertIn("ref: ${{ github.event.pull_request.base.sha }}", workflow)
        self.assertIn("ref: ${{ needs.candidate.outputs.target }}", workflow)
        self.assertIn("    name: " + release_pr.GATE + "\n", workflow)
        self.assertEqual(release_pr.WORKFLOW, ".github/workflows/release-pr.yml")
        versions = {name: re.findall(r"java-version: (.*)", read(name))
                    for name in ("release", "release-dry-run", "release-pr")}
        self.assertEqual(len(versions["release"]), 1)
        self.assertEqual(versions["release"], versions["release-pr"])
        self.assertEqual(versions["release"], versions["release-dry-run"])


if __name__ == "__main__":
    unittest.main()
