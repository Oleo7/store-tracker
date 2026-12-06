"""Check the real save acknowledgement helper with Node, plus handler wiring."""
from pathlib import Path
import shutil
import subprocess
from unittest import TestCase, skipUnless


HTML = Path(__file__).resolve().parents[1] / "index.html"


class ContactSaveFrontendTests(TestCase):
    @skipUnless(shutil.which("node"), "Node.js required")
    def test_explicit_acknowledgement_is_required(self):
        script = r'''
const fs = require("node:fs"), vm = require("node:vm"), assert = require("node:assert/strict");
const html = fs.readFileSync(process.argv[1], "utf8");
const start = html.indexOf("  function confirmedContactSave(");
assert.ok(start >= 0);
const src = html.slice(start, html.indexOf("\n  }", start)+4);
const ctx = vm.createContext({});
vm.runInContext(src, ctx);
const ok = {ok:true, status:200}, complete = {ok:true, contact_saved:true, status:"saved"};
assert.equal(ctx.confirmedContactSave(ok, complete), true);
assert.equal(ctx.confirmedContactSave(ok, {...complete, duplicate:true}), true);
assert.equal(ctx.confirmedContactSave(ok, {}), false);
assert.equal(ctx.confirmedContactSave(ok, {ok:true}), false);
assert.equal(ctx.confirmedContactSave(ok, {...complete, status:"partial"}), false);
assert.equal(ctx.confirmedContactSave({ok:true,status:207}, complete), false);
assert.equal(ctx.confirmedContactSave({ok:false,status:503}, complete), false);
'''
        subprocess.run(["node", "-e", script, str(HTML)], check=True, capture_output=True, text=True)

    def test_save_refreshes_without_awaiting_and_preserves_retry_payload(self):
        html = HTML.read_text(encoding="utf-8")
        start = html.index('document.getElementById("form-save-btn").addEventListener("click"')
        handler = html[start:html.index("\n  });", start)]
        self.assertIn("confirmedContactSave(res, result)", handler)
        self.assertIn("saveConfirmed = true", handler)
        self.assertIn("if (saveConfirmed)", handler)
        self.assertIn("contactRetryPayload = payload", handler)
        self.assertIn("void refreshWorkflowViews({ planning: true })", handler)
        self.assertIn("void refreshWorkflowViews()", handler)
        self.assertNotIn("await refreshWorkflowViews", handler)
