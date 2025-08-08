from flask import Blueprint, jsonify, request
from .tasks import add, process_data
import os
from google.cloud import pubsub_v1

main_bp = Blueprint('main', __name__)

@main_bp.route('/')
def index():
    return jsonify({
        "status": "ok",
        "message": "TNSO Celery Explorer API is running with Pub/Sub"
    })

@main_bp.route('/add', methods=['POST'])
def add_numbers():
    data = request.get_json()
    x = data.get('x', 0)
    y = data.get('y', 0)
    
    # Submit task to Celery
    task = add.delay(x, y)
    
    return jsonify({
        "status": "Task submitted",
        "task_id": task.id
    })

@main_bp.route('/process', methods=['POST'])
def process():
    data = request.get_json()
    input_data = data.get('data', '')
    
    # Submit task to Celery
    task = process_data.delay(input_data)
    
    return jsonify({
        "status": "Processing task submitted",
        "task_id": task.id
    })

@main_bp.route('/task/<task_id>')
def get_task_status(task_id):
    # Get the project ID from environment
    project_id = os.environ.get('PUBSUB_PROJECT_ID', 'cto-tinaa-pltf-svc-lab-159cfb')
    
    # Create a Pub/Sub subscriber client
    subscriber = pubsub_v1.SubscriberClient()
    
    # Create a subscription to get the task result
    subscription_id = f"result-check-{task_id}"
    subscription_path = subscriber.subscription_path(project_id, subscription_id)
    topic_path = subscriber.topic_path(project_id, "celery-results")
    
    try:
        # Create a temporary subscription with a filter for this task_id
        subscriber.create_subscription(
            request={
                "name": subscription_path, 
                "topic": topic_path,
                "filter": f"attributes.task_id = \"{task_id}\""
            }
        )
    except Exception:
        # Subscription might already exist
        pass
    
    # Pull message
    response = subscriber.pull(
        request={"subscription": subscription_path, "max_messages": 1}
    )
    
    if response.received_messages:
        message = response.received_messages[0]
        ack_id = message.ack_id
        result_data = message.message.data.decode('utf-8')
        
        # Acknowledge the message
        subscriber.acknowledge(
            request={"subscription": subscription_path, "ack_ids": [ack_id]}
        )
        
        # Delete temporary subscription
        try:
            subscriber.delete_subscription(
                request={"subscription": subscription_path}
            )
        except Exception:
            pass
        
        return jsonify({
            'status': 'SUCCESS',
            'result': result_data
        })
    else:
        # Delete temporary subscription
        try:
            subscriber.delete_subscription(
                request={"subscription": subscription_path}
            )
        except Exception:
            pass
        
        return jsonify({
            'status': 'PENDING',
            'result': None
        })