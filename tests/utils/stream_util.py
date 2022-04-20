from conf.cfg import properties
import utils.http_util as http_util
import logging

logger = logging.getLogger(__name__)

def start(stream):
    base_url = properties['sc.base.url']
    start_stream_url = base_url + 'api/v1/streams/start'
    return http_util.post(start_stream_url, stream)

def stop(stream):
    body = {}
    base_url = properties['sc.base.url']
    stop_stream_url = base_url + 'api/v1/streams/{streamId}/stop'.format(streamId=stream['streamId'])
    return http_util.post(stop_stream_url, body)

def stream_status(stream):
    base_url = properties['sc.base.url']
    status_url = base_url + 'api/v1/streams/status'
    return http_util.get(status_url)

def health():
    base_url = properties['sc.base.url']
    health_url = base_url + 'actuator/health'
    headers = {'Content-Type': 'application/json'}
    return http_util.get(health_url, headers)

def info():
    base_url = properties['sc.base.url']
    info_url = base_url + 'actuator/info'
    headers = {'Content-Type': 'application/json'}
    return http_util.get(info_url, headers)