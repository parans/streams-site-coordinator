import utils.stream_util as stream_util
import json
import time
import logging

logger = logging.getLogger(__name__)

def stream_template():
    with open('conf/stream_template.json') as f:
        return json.load(f)

def test_site_coordinator_actuator():
    status = stream_util.health()
    assert status['status'] == 'UP', 'Expected SC status as UP'
    info = stream_util.info()
    assert info['name'] == 'streams-site-coordinator-service', 'Unexpected value'