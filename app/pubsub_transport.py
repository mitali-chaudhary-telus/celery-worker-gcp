from kombu.transport import virtual
from google.cloud import pubsub_v1
import os
import json
import time
import uuid

class Channel(virtual.Channel):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.project_id = os.environ.get('PUBSUB_PROJECT_ID')
        self.publisher = pubsub_v1.PublisherClient()
        self.subscriber = pubsub_v1.SubscriberClient()
        
    def _put(self, queue, message):
        """Publish message to Pub/Sub topic."""
        topic_path = self.publisher.topic_path(self.project_id, queue)
        
        # Ensure topic exists
        try:
            self.publisher.get_topic(request={"topic": topic_path})
        except Exception:
            self.publisher.create_topic(request={"name": topic_path})
            
        # Publish message
        message_data = json.dumps(message).encode('utf-8')
        future = self.publisher.publish(topic_path, data=message_data)
        future.result()  # Wait for message to be published
        
    def _get(self, queue):
        """Pull message from Pub/Sub subscription."""
        subscription_id = f"{queue}-sub"
        topic_path = self.publisher.topic_path(self.project_id, queue)
        subscription_path = self.subscriber.subscription_path(self.project_id, subscription_id)
        
        # Ensure subscription exists
        try:
            self.subscriber.get_subscription(request={"subscription": subscription_path})
        except Exception:
            try:
                self.subscriber.create_subscription(
                    request={"name": subscription_path, "topic": topic_path}
                )
            except Exception:
                pass
            
        # Pull message
        response = self.subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 1}
        )
        
        if response.received_messages:
            message = response.received_messages[0]
            ack_id = message.ack_id
            data = json.loads(message.message.data.decode('utf-8'))
            
            # Acknowledge the message
            self.subscriber.acknowledge(
                request={"subscription": subscription_path, "ack_ids": [ack_id]}
            )
            
            return data
        
        return None

class Transport(virtual.Transport):
    Channel = Channel

class PubSubBackend:
    """A simple result backend using Pub/Sub."""
    
    def __init__(self, project_id):
        self.project_id = project_id
        self.publisher = pubsub_v1.PublisherClient()
        self.subscriber = pubsub_v1.SubscriberClient()
        self.result_topic = "celery-results"
        self.result_topic_path = self.publisher.topic_path(self.project_id, self.result_topic)
    
    def store_result(self, task_id, result, status):
        """Store task result in Pub/Sub."""
        result_data = {
            'task_id': task_id,
            'result': result,
            'status': status
        }
        message_data = json.dumps(result_data).encode('utf-8')
        self.publisher.publish(
            self.result_topic_path, 
            data=message_data,
            task_id=task_id
        )
    
    def get_result(self, task_id):
        """Get task result from Pub/Sub."""
        subscription_id = f"result-{task_id}"
        subscription_path = self.subscriber.subscription_path(self.project_id, subscription_id)
        
        # Create subscription with filter for specific task_id
        try:
            self.subscriber.create_subscription(
                request={
                    "name": subscription_path, 
                    "topic": self.result_topic_path,
                    "filter": f"attributes.task_id = \"{task_id}\""
                }
            )
        except Exception:
            pass
        
        # Pull message
        response = self.subscriber.pull(
            request={"subscription": subscription_path, "max_messages": 1}
        )
        
        result = None
        if response.received_messages:
            message = response.received_messages[0]
            ack_id = message.ack_id
            result = json.loads(message.message.data.decode('utf-8'))
            
            # Acknowledge the message
            self.subscriber.acknowledge(
                request={"subscription": subscription_path, "ack_ids": [ack_id]}
            )
        
        # Delete temporary subscription
        try:
            self.subscriber.delete_subscription(
                request={"subscription": subscription_path}
            )
        except Exception:
            pass
        
        return result