import os
import json
import shutil
import requests
import pathway as pw
from pathway.xpacks.llm.parsers import PypdfParser

def download_pdf(url, folder="./pdf_input"):
    if not os.path.exists(folder):
        os.makedirs(folder)
    name = url.split("?")[0].split("/")[-1]
    if not name.endswith(".pdf"):
        name = "document.pdf"
    path = os.path.join(folder, name)
    headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/pdf"}
    r = requests.get(url, headers=headers, timeout=30)
    r.raise_for_status()
    with open(path, "wb") as f:
        f.write(r.content)
    return path

def parse_pdfs(folder="./pdf_input", out_file="./pdf_output.jsonl"):
    parser = PypdfParser()
    files = pw.io.fs.read(folder, format="binary", mode="static", with_metadata=True)
    parsed = files.select(result=parser(pw.this.data))
    pw.io.jsonlines.write(parsed, out_file)
    pw.run()
    return out_file

def cleanup(folder="./pdf_input"):
    if os.path.exists(folder):
        shutil.rmtree(folder)

def process_pdf(url):
    pdf_path = download_pdf(url)
    output_file = parse_pdfs()
    cleanup()
    result = {"metadata": {"source": url, "filename": os.path.basename(pdf_path)}, "content": []}
    if os.path.exists(output_file):
        with open(output_file, "r", encoding="utf-8") as f:
            result["content"] = [json.loads(line) for line in f]
    return result

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python pdf_parser.py <pdf_url>")
        sys.exit(1)

    url = sys.argv[1]
    process_pdf(url)