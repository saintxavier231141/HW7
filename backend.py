import json
import re
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

MODEL = "php-regex-v1"
DELAY = 1.0
LEVELS = [
    ("lead", r"\b(?:team[ -]?lead\w*|lead|тим[ -]?лид\w*|ведущ\w*|руководител\w* групп\w*)\b"),
    ("senior", r"\b(?:senior|sr|сень?ор\w*|синь?ор\w*|старш\w*)\b"),
    ("middle", r"\b(?:middle|mid|мидл\w*|миддл\w*|средн\w* уровня)\b"),
    ("junior", r"\b(?:junior|jr|джун\w*|младш\w*|стажер\w*|начинающ\w*)\b")
]
MODES = [
    ("гибрид", r"\b(?:гибрид\w*|hybrid|смешанн\w* (?:формат|график)|частичн\w* удал\w*)\b"),
    ("удалённо", r"\b(?:удален\w*|дистанционн\w*|remote|из дома|из любой точки\w*|на дому)\b"),
    ("офис", r"\b(?:офис\w*|on[ -]?site|очно)\b")
]


def clean(text):
    return re.sub(r"\s+", " ", text.lower().replace("ё", "е"))


def grade(title, body):
    for text in (clean(title), clean(body)):
        for level, pattern in LEVELS:
            if re.search(pattern, text):
                return level
    return "unknown"


def work_format(text):
    text = re.sub(r"\b(?:не|нет|без)\s+(?:удален\w*|офис\w*|гибрид\w*)", "", clean(text))
    text = re.sub(r"\bудален\w* (?:нет|не предусмотрен\w*|исключен\w*)", "", text)
    return next((mode for mode, pattern in MODES if re.search(pattern, text)), "не указано")


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        row = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        result = {"grade": grade(row["name"], row["description"]),
                  "work_format": work_format(row["name"] + " " + row["description"]),
                  "model": MODEL}
        time.sleep(DELAY)
        data = json.dumps(result,ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type","application/json")
        self.send_header("Content-Length",str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except ConnectionError:
            print("client disconnected",row["vacancy_id"])


if __name__ == "__main__":
    HTTPServer(("127.0.0.1",18707), Handler).serve_forever()
