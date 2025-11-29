import os
import json
import time
import requests
import shutil
import pathway as pw
from pathway.xpacks.llm.parsers import PypdfParser

RAG_DATA_DIR = "./rag_data"
PDF_TRACKER_FILE = "./processed_pdfs.json"
PDF_INPUT_DIR = "./pdf_input"
PDF_OUTPUT_FILE = "./pdf_output.jsonl"

def get_nse_pdf_urls(symbol):
    base_url = "https://www.nseindia.com"
    api_url = f"{base_url}/api/corporate-announcements"

    session = requests.Session()
    session.headers.update({
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': 'application/json, text/plain, */*',
        'Accept-Language': 'en-US,en;q=0.9',
        'Connection': 'keep-alive',
        'Referer': 'https://www.nseindia.com/',
    })

    print(f"Getting cookies for {symbol}...")
    try:
        session.get(base_url, timeout=10)
        time.sleep(2)
    except Exception as e:
        print(f"Warning: {e}")

    params = {'symbol': symbol.upper(), 'index': 'equities'}

    try:
        r = session.get(api_url, params=params, timeout=20)
        r.raise_for_status()
        data = r.json()
        announcements = data if isinstance(data, list) else data.get('data', [])
        print(f"Found {len(announcements)} announcements")
    except Exception as e:
        print(f"Error fetching announcements: {e}")
        return []

    pdfs = []
    for ann in announcements:
        pdf_path = ann.get('attchmntFile') or ann.get('an') or ann.get('attachmentFile')
        
        if pdf_path:
            if not pdf_path.startswith('http'):
                if not pdf_path.startswith('/'):
                    pdf_path = '/' + pdf_path
                pdf_url = base_url + pdf_path
            else:
                pdf_url = pdf_path
            
            pdf_info = {
                'url': pdf_url,
                'subject': ann.get('subject', 'No subject'),
                'date': ann.get('an_dt', 'N/A'),
                'symbol': ann.get('symbol', symbol)
            }
            pdfs.append(pdf_info)
    
    print(f"Found {len(pdfs)} PDF URLs for {symbol}")
    return pdfs


def download_pdf(url, folder=PDF_INPUT_DIR):
    # download a pdf
    os.makedirs(folder, exist_ok=True)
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


def parse_pdfs_simple(folder=PDF_INPUT_DIR, out_file=PDF_OUTPUT_FILE):
    # Parse pdf using pathway
    parser = PypdfParser()
    files = pw.io.fs.read(folder, format="binary", mode="static", with_metadata=True)
    parsed = files.select(text=parser(pw.this.data))
    pw.io.jsonlines.write(parsed, out_file)
    pw.run()
    return out_file


def extract_text_from_jsonl(jsonl_file):
    # Extract text from jsonl given by pathway
    text_parts = []
    
    if not os.path.exists(jsonl_file):
        return ""
    
    with open(jsonl_file, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                data = json.loads(line)
                # Pathway output structure: {"text": "..."}
                text = data.get('text', '')
                if text:
                    text_parts.append(str(text))
            except:
                continue
    
    return "\n".join(text_parts).strip()


def process_pdf(url, metadata):
    try:
        # Clean up before processing
        if os.path.exists(PDF_INPUT_DIR):
            shutil.rmtree(PDF_INPUT_DIR)
        if os.path.exists(PDF_OUTPUT_FILE):
            os.remove(PDF_OUTPUT_FILE)
        
        # Download
        download_pdf(url)
        
        # Parse with Pathway
        parse_pdfs_simple()
        
        # Extract text
        text_content = extract_text_from_jsonl(PDF_OUTPUT_FILE)
        
        # Clean up
        if os.path.exists(PDF_INPUT_DIR):
            shutil.rmtree(PDF_INPUT_DIR)
        if os.path.exists(PDF_OUTPUT_FILE):
            os.remove(PDF_OUTPUT_FILE)
        
        article = {
            "title": metadata.get('subject', 'Corporate Announcement'),
            "url": url,
            "date": metadata.get('date'),
            "body": text_content,
            "source": f"NSE India - {metadata.get('symbol', '')}",
            "image": None,
            "publish_date": metadata.get('date'),
            "text": text_content,
            "authors": None,
            "top_image": None,
            "keywords": [metadata.get('symbol', '')],
            "summary": metadata.get('subject', '')
        }
        
        return article
        
    except Exception as e:
        print(f"Error: {e}")
        # Clean up on error
        if os.path.exists(PDF_INPUT_DIR):
            shutil.rmtree(PDF_INPUT_DIR)
        if os.path.exists(PDF_OUTPUT_FILE):
            os.remove(PDF_OUTPUT_FILE)
        return None


def load_processed():
    if not os.path.exists(PDF_TRACKER_FILE):
        return []
    with open(PDF_TRACKER_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def save_processed(processed):
    with open(PDF_TRACKER_FILE, "w", encoding="utf-8") as f:
        json.dump(processed, f, indent=2)


def update_pdfs(symbol, max_pdfs=10):
    print(f"Checking for new PDFs for {symbol}")
    
    os.makedirs(RAG_DATA_DIR, exist_ok=True)

    # Load already processed URLs
    processed = set(load_processed())
    print(f"Already processed: {len(processed)} PDFs")

    # Fetch all available PDF URLs
    current = get_nse_pdf_urls(symbol)

    if not current:
        print("No PDFs found for this symbol")
        return

    # Find new ones
    new_pdfs = [pdf for pdf in current if pdf['url'] not in processed]
    
    if max_pdfs:
        new_pdfs = new_pdfs[:max_pdfs]

    if not new_pdfs:
        print("No new PDFs found. Everything is up to date!")
        return

    print(f"\nFound {len(new_pdfs)} new PDFs to process!")
    
    # Process each new PDF
    success_count = 0
    failed_count = 0

    for i, pdf_info in enumerate(new_pdfs, 1):
        url = pdf_info['url']
        try:
            print(f"\n[{i}/{len(new_pdfs)}] Processing: {pdf_info['subject'][:60]}")
            print(f"Date: {pdf_info['date']}")
            
            # Process PDF
            data = process_pdf(url, metadata=pdf_info)
            
            if data and data.get('text'):
                # Save to rag_data with unique filename
                safe_filename = os.path.basename(url.split('?')[0]).replace('.pdf', '.json')
                out_file = os.path.join(RAG_DATA_DIR, safe_filename)
                
                with open(out_file, "w", encoding="utf-8") as f:
                    json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
                
                print(f"Saved: {safe_filename} ({len(data['text'])} chars)")
                processed.add(url)
                success_count += 1
            else:
                print(f"Failed - no text extracted")
                failed_count += 1
                
        except KeyboardInterrupt:
            save_processed(list(processed))
            return
            
        except Exception as e:
            print(f"Error: {e}")
            failed_count += 1
        
        time.sleep(1)

    # Update tracker
    save_processed(list(processed))
    print(f"Successfully processed: {success_count}/{len(new_pdfs)}")
    print(f"Failed: {failed_count}")
    print(f"Data saved to: {os.path.abspath(RAG_DATA_DIR)}")

if __name__ == "__main__":
    import os

    # Check if running from scheduler
    env_symbol = os.environ.get("QUERY")
    env_max = os.environ.get("MAX_PDFS")

    if env_symbol:
        symbol = env_symbol.strip().upper()
        max_pdfs = None if (env_max and env_max.lower() == "all") else int(env_max or 10)
        print(f"Running filings scraper for {symbol} (max_pdfs={max_pdfs})")
    else:
        symbol = input("Enter NSE stock symbol (default: FINPIPE): ").strip().upper() or "FINPIPE"
        max_pdfs_input = input("Max PDFs to process (default: 10, 'all' for unlimited): ").strip()
        max_pdfs = None if max_pdfs_input.lower() == "all" else int(max_pdfs_input) if max_pdfs_input else 10

    update_pdfs(symbol, max_pdfs=max_pdfs)
