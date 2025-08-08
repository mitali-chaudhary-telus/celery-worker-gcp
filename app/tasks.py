from .celery_app import celery_app
import time
import logging

logger = logging.getLogger(__name__)

@celery_app.task(name="tasks.add")
def add(x, y):
    """Simple task that adds two numbers"""
    logger.info(f"Adding {x} + {y}")
    # Simulate a time-consuming task
    time.sleep(5)
    result = x + y
    return result

@celery_app.task(name="tasks.process_data")
def process_data(data):
    """Process some data"""
    logger.info(f"Processing data: {data}")
    # Simulate processing
    time.sleep(10)
    result = f"Processed: {data}"
    return result