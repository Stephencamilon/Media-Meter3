import json
import logging
import os
import time
import uuid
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

def load_sources(path):
    with open(path, "r") as f:
        data = json.load(f)
    
    valid = []
    for entry in data:
        if all(k in entry for k in ["id", "url", "month", "year", "priority"]):
            valid.append(entry)
        else:
            logger.warning(f"Skipping malformed entry: {entry}")
    
    logger.info(f"Loaded {len(valid)} sources")
    return valid

def extract_links(html):
    soup = BeautifulSoup(html, "html.parser")
    links = set()
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "/thebookshelf/showdocs/" in href:
            if href.startswith("/"):
                href = "https://elibrary.judiciary.gov.ph" + href
            links.add(href)
    return list(links)


def main():
    
    redis_host = os.getenv("REDIS_HOST")
    redis_port = int(os.getenv("REDIS_PORT"))
    r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
    
    try:
        r.ping()
    except Exception as e:
        logger.error(f"Redis connection failed: {e}")
        return
    
    queue = os.getenv("QUEUE_LINKS", "queue:decision_links")
    sources_file = os.getenv("SOURCES_FILE", "../sources.json")
    sources = load_sources(sources_file)
    
    total_links = 0
    total_published = 0
    
    for source in sources:
        source_id = source["id"]
        url = source["url"]
        logger.info(f"Processing {source_id}")
        
        try:
            resp = fetch_page(url)
        except Exception as e:
            logger.error(f"Failed to fetch {url}: {e}")
            continue
        
        links = extract_links(resp.text)
        total_links += len(links)
        logger.info(f"Found {len(links)} decisions in {source_id}")
        
        for link in links:
            task = {
                "task_id": str(uuid.uuid4()),
                "decision_url": link,
                "source_id": source_id,
                "month": source["month"],
                "year": source["year"],
                "priority": source["priority"],
                "published_at": datetime.now().isoformat() + "Z",
            }
            r.rpush(queue, json.dumps(task))
            total_published += 1
    
    logger.info(f"Done. Found {total_links} links, published {total_published} tasks")

if __name__ == "__main__":
    main()
