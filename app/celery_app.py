import os
from celery import Celery
from kombu.transport.virtual import Transport
from .pubsub_transport import Transport as PubSubTransport

# Register the Pub/Sub transport
Transport.register('pubsub', PubSubTransport)

def make_celery(app_name=__name__):
    project_id = os.environ.get('PUBSUB_PROJECT_ID', 'cto-tinaa-pltf-svc-lab-159cfb')
    
    # Create broker URL using custom transport
    broker_url = f'pubsub://'
    
    # Create Celery instance
    celery = Celery(
        app_name,
        broker=broker_url,
        # We'll use our custom backend implementation
        backend=None
    )
    
    # Configure Celery to use Pub/Sub
    celery.conf.update(
        broker_transport_options={
            'project_id': project_id,
            'topic': 'tnso-celery-tasks',
        },
        task_serializer='json',
        accept_content=['json'],
        result_serializer='json',
        timezone='UTC',
        enable_utc=True,
    )
    
    # Add custom result backend
    from .pubsub_transport import PubSubBackend
    celery.backend = PubSubBackend(project_id)
    
    return celery

# Create the Celery instance
celery_app = make_celery()