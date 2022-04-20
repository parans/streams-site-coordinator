import pytest
from confluent_kafka import Producer
import socket

from inspect import getsourcefile
import os.path
import sys

current_path = os.path.abspath(getsourcefile(lambda:0))
current_dir = os.path.dirname(current_path)
parent_dir = current_dir[:current_dir.rfind(os.path.sep)]

sys.path.insert(0, parent_dir)

from conf.topics_cfg import topic_list
from conf.cfg import config
import pytest
from confluent_kafka.admin import AdminClient, NewTopic

kafka_host = config['kafka_bootstrap_servers']
sasl_user = config['kafka_sasl_username']
sasl_pw = config['kafka_sasl_password']


def topic_exists(client, topic_name):
    """Checks if the given topic exists"""
    topic_metadata = client.list_topics(timeout=5)
    for t in topic_metadata.topics.values():
        if t.topic == topic_name:
            return True
    return False


def list_all_topics(client):
    """Lists all the available topics"""
    topic_metadata = client.list_topics(timeout=5)
    print('Listing existing topics: ')
    for t in topic_metadata.topics.values():
        print(t.topic)


def test_create_topic():
    """Checks for topic and creates the topic if it does not exist"""

    client = AdminClient({
        'bootstrap.servers': "{}".format(kafka_host),
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': "{}".format(sasl_user),
        'sasl.password': "{}".format(sasl_pw),
        'linger.ms': 5000,
        'acks': 0,
        'client.id': socket.gethostname()
    })
    # list all available topics
    list_all_topics(client)

    # check if a given topic already exists
    for topic_name in topic_list:
        if topic_exists(client, topic_name):

            print(f"{topic_name} already exists")
        else:
            new_topics = [
                NewTopic(topic_name, num_partitions=3, replication_factor=3)]
            fs = client.create_topics(new_topics)

            # Wait for each operation to finish.
            for topic, f in fs.items():
                try:
                    f.result()  # The result itself is None
                    print("Topic {} created".format(topic))
                except Exception as e:
                    print("Failed to create topic {}: {}".format(topic, e))
