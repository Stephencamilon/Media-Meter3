import json
import logging
import os
import time
from datetime import datetime

import redis
from pymongo import MongoClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

def enrich_with_llm(full_text):
    time.sleep(0.2)  # Simulate API call
    return {
        "summary": "This decision addresses a legal matter in the Philippine court system.",
        "topics": ["procedure", "jurisdiction"],
        "sentiment": "Mixed",
        "landmark": False,
    }


def main():
    
    redis_host = os.getenv("REDIS_HOST")
    redis_port = int(os.getenv("REDIS_PORT"))
    r = redis.Redis(host=redis_host, port=redis_port, decode_responses=True)
    
    mongo_uri = os.getenv("MONGO_URI")
    client = MongoClient(mongo_uri)
    db = client.get_default_database()
    coll = db.get_collection("sc_decisions")
    
    # Create unique index on gr_number for idempotency
    coll.create_index("gr_number", unique=True)
    
    in_queue = os.getenv("QUEUE_PAYLOADS", "queue:decision_payloads")
    logger.info(f"Consumer 2 started. Listening on {in_queue}")
    # Listen on Queue 2 (blocking pop, same as Consumer 1)
    # Parse the payload
    
    while True:
        try:
            _, raw = r.blpop(in_queue, timeout=5)
            if raw is None:
                continue
            
            payload = json.loads(raw)
            gr = payload.get("gr_number")
            full_text = payload.get("full_text")
            
            # Check if the payload has the two CRITICAL fields:
            # - gr_number: Without this, we can't identify the decision
            # - full_text: This is what we're storing and enriching
            # If either is missing, discard the payload and move to the next one
            
            if not gr or not full_text:
                logger.warning(f"Discarding incomplete payload: {gr}")
                continue
            
            payload["llm_insights"] = enrich_with_llm(full_text)
            payload["stored_at"] = datetime.now().isoformat() + "Z"
            
            # Create the MongoDB document from the payload (remove internal task_id)
            # replace_one({"gr_number": gr}, doc, upsert=True):
            #   - Find: Find the document where gr_number matches
            #   - Replace: Replace it with the new document
            #   - upsert=True: If not found, insert it
            
            doc = {k: v for k, v in payload.items() if k != "task_id"}
            
            result = coll.replace_one({"gr_number": gr}, doc, upsert=True)
            
            if result.matched_count == 0:
                logger.info(f"Inserted {gr}")
            else:
                logger.info(f"Updated {gr}")
            
        except Exception as e:
            logger.exception(f"Consumer 2 error: {e}")
            time.sleep(1)

if __name__ == "__main__":
    main()
