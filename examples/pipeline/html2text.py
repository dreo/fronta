"""Runs in the sandbox: `{"path": ...}` on stdin, the text of this HTML file on stdout."""

import json
import sys
from html.parser import HTMLParser
from pathlib import Path


class Text(HTMLParser):
    hidden = 0

    def handle_starttag(self, tag: str, attrs: object) -> None:
        del attrs
        self.hidden += tag in ("script", "style")

    def handle_endtag(self, tag: str) -> None:
        self.hidden -= tag in ("script", "style")

    def handle_data(self, data: str) -> None:
        if not self.hidden and data.strip():
            sys.stdout.write(data.strip() + "\n")


Text().feed(Path(json.load(sys.stdin)["path"]).read_text())
