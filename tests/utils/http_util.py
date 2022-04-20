from urllib import response
from conf.cfg import properties

import requests
import json
import logging
import os

logger = logging.getLogger(__name__)
sa_token =''

def token():
    url = properties['auth.url']
    headers = {'Content-Type': 'application/x-www-form-urlencoded'}
    body = {'password': os.environ.get('SERVICE_USER_PASSWORD', properties['service.password']),
    'response_type': 'token id_token',
    'client_id': os.environ.get('CLIENT_ID', properties['client.id']),
    'client_secret': os.environ.get('CLIENT_SECRET', properties['client.secret']),
    'grant_type': 'password',
    'username': os.environ.get('SERVICE_USER_NAME', properties['service.username'])}

    response = requests.post(url, data=body, headers=headers)
    if response.status_code != 200 and response.status_code != 202 :
        raise Exception("POST request failed status_code:" + str(response.status_code) + ", reason:" + response.reason)
    return response.json()['access_token']

def default_headers():
    global sa_token
    headers = {}
    headers['Content-Type'] = 'application/json'
    if sa_token == '':
        sa_token = token()
    headers['Authorization'] = 'Bearer '+ sa_token
    return headers

def post(url, payload):
    global sa_token
    while True:
        response=requests.post(url, data=json.dumps(payload), headers=default_headers(), verify=False)
        logger.info("POST request url: {url}, status_code: {status_code}):".format(url=url, status_code=str(response.status_code)))
        if response.status_code != 200 and response.status_code != 202 and response.status_code != 204:
            if response.status_code == 401:
                sa_token = token()
                continue
            else:
                raise Exception("POST request failed status_code:" + str(response.status_code) + ", reason:" + response.reason)
        if response.status_code == 204:
            return
        return response.json()

def get(url, hdrs=None):
    global sa_token
    while True:
        request_header = default_headers() if hdrs == None else hdrs
        response = requests.get(url, headers=request_header, verify=False)
        logger.info("GET request url: {url}, status_code: {status_code}):".format(url=url, status_code=str(response.status_code)))
        if response.status_code != 200:
            if response.status_code == 401:
                sa_token = token()
                continue
            else:
                raise Exception("GET request failed status_code:" + str(response.status_code) + ", reason:" + response.reason)
        return response.json()
