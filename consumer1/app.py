import json
import logging
import os
import time
from datetime import datetime

import redis
import requests
from bs4 import BeautifulSoup

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

_last_request_time = 0

def rate_limited(min_interval):
    def decorator(func):
        def wrapper(*args, **kwargs):
            global _last_request_time
            elapsed = time.time() - _last_request_time
            if elapsed < min_interval:
                time.sleep(min_interval - elapsed)
            result = func(*args, **kwargs)
            _last_request_time = time.time()
            return result
        return wrapper
    return decorator

@rate_limited(1.0)
def fetch_page(url):
    resp = requests.get(url, timeout=10)
    resp.raise_for_status()
    return resp

def parse_decision(html):
    soup = BeautifulSoup(html, "html.parser")
    
    # Extract GR number
    gr_tag = soup.find(text=lambda t: t and "G.R." in t)
    gr_number = gr_tag.strip() if gr_tag else None
    
    title = None
    h1 = soup.find("h1")
    if h1:
        title = h1.get_text(strip=True)
    
    division = None
    ponente = None
    for b in soup.find_all("b"):
        txt = b.get_text(strip=True)
        if "EN BANC" in txt or "DIVISION" in txt:
            division = txt
        if txt.endswith("J.:"):
            ponente = txt
    
    decision_date = None
    if gr_tag and gr_tag.parent:
        decision_date = gr_tag.parent.get_text()
    
    full_text = soup.get_text(separator="\n", strip=True)
    
    return {
        "gr_number": gr_number,
        "title": title,
        "division": division,
        "ponente": ponente,
        "decision_date": decision_date,
        "full_text": full_text,
    }

def main():
    
    redis_host = os.getenv("REDIS_HOST")
    redis_port = int(os.getenv("REDIS_PORT"))
    r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
    
    in_queue = os.getenv("QUEUE_LINKS", "queue:decision_links")
    out_queue = os.getenv("QUEUE_PAYLOADS", "queue:decision_payloads")
    
    logger.info(f"Consumer 1 started. Listening on {in_queue}")
    
    
    while True:
        try:
            _, raw = r.blpop(in_queue, timeout=5)
            if raw is None:
                continue
            
            task = json.loads(raw)
            url = task.get("decision_url")
            
            logger.info(f"Scraping: {url}")
            
            # What's happening:
            # Fetch the decision page (with rate limiting)
            # Parse it to extract fields
            # If successful, log the GR number
            # If it fails, catch the error, log it, and set empty data 
            
            try:
                resp = fetch_page(url)
                data = parse_decision(resp.text)
                gr = data.get("gr_number")
                logger.info(f"Scraped {gr} successfully")
            except Exception as e:
                logger.error(f"Failed to scrape {url}: {e}")
                data = {"gr_number": None, "full_text": ""}
            
            # What's happening:
            # Merge the original task metadata with the scraped data
            # Add a timestamp for when we scraped this decision
            # Push the complete payload to Queue 2 for Consumer 2
            
            payload = {**task, **data}
            payload["scraped_at"] = datetime.now().isoformat() + "Z"
            
            r.rpush(out_queue, json.dumps(payload))
            
        except Exception as e:
            logger.exception(f"Consumer 1 error: {e}")
            time.sleep(1)

if __name__ == "__main__":
    main()

